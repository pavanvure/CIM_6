#!/usr/bin/env bash
# neo4j_compare_csv.sh - compare one orgId (and one or more versions) between two Neo4j databases
#                        and write the results as CSV files.
#
#   nodes.csv                     node count per label set, source vs target, difference, status, comment
#   relationships.csv             relationship count per (labels)-[:TYPE]->(labels), src vs tgt, comment
#   properties.csv                per label / relationship type: property, data type, how many have it, comment
#   property_values.csv           (COMPARE_VALUES=1) every property value by mRID that differs
#   relationship_details.csv      (COMPARE_VALUES=1) every relationship by (mRID)-[:TYPE]->(mRID) that differs
#   bidirectional_relationships.csv  pairs (A)-[r1]->(B) AND (B)-[r2]->(A) found on each side;
#                                    expected in -2 (post-switching) versions (closed bus tie), unexpected otherwise
#   summary.csv                   one line per version per check
#
# Fill in the CONFIG block and run:   ./neo4j_compare_csv.sh
# Optional overrides:  --org CAISO  --versions DB137-1,DB137-2  --values  --out-dir DIR
# Needs: bash 4+, cypher-shell (Neo4j 5.x), awk, sed, sort, join.
# Exit:  0 = everything matches, 1 = differences found, 2 = a query failed

set -uo pipefail
shopt -u patsub_replacement 2>/dev/null || true

# ==================================================================================
#  CONFIG
# ==================================================================================
SRC_NAME="DEV"                      # used as the column heading in the CSVs
SRC_URI="bolt://dev-server:7687"
SRC_USER="neo4j"
SRC_PASS=""                         # empty -> env NEO4J_SRC_PASSWORD, else prompted
SRC_DB=""                           # empty -> default database

TGT_NAME="INT"
TGT_URI="bolt://int-server:7687"
TGT_USER="neo4j"
TGT_PASS=""                         # empty -> env NEO4J_TGT_PASSWORD, else prompted
TGT_DB=""

ORG_ID="CAISO"
VERSIONS=("DB137-1" "DB137-2")      # same version name on both sides.
                                    # To compare different names use "SRC=TGT", e.g. "DB137-1=DB137-2"

ORG_PROP="orgId"
VER_PROP="version"
KEY_PROP="mRID"                     # used to match nodes for COMPARE_VALUES

COMPARE_VALUES=0                    # 1 = also compare every property value and every relationship by mRID
IGNORE_PROPS=""                     # e.g. "createdAt,updatedAt" - skipped in the value comparison

OUT_DIR=""                          # empty -> ./neo4j_compare_<timestamp>
TIMEOUT=""                          # seconds per query per side, empty = no limit
CYPHER_SHELL="${CYPHER_SHELL:-cypher-shell}"   # or a full path, e.g. /opt/neo4j/bin/cypher-shell
# ================================================================== end of CONFIG

while [[ $# -gt 0 ]]; do
  case "$1" in
    --org) ORG_ID=$2; shift 2 ;;
    --versions) IFS=',' read -ra VERSIONS <<< "$2"; shift 2 ;;
    --values) COMPARE_VALUES=1; shift ;;
    --out-dir) OUT_DIR=$2; shift 2 ;;
    -h|--help) sed -n '2,17p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "Unknown option: $1" >&2; exit 2 ;;
  esac
done

command -v "$CYPHER_SHELL" >/dev/null || {
  echo "cypher-shell not found. Set CYPHER_SHELL in the CONFIG block to its full path." >&2; exit 2; }
SRC_PASS=${SRC_PASS:-${NEO4J_SRC_PASSWORD:-}}
TGT_PASS=${TGT_PASS:-${NEO4J_TGT_PASSWORD:-}}
[[ -z $SRC_PASS ]] && { read -rsp "$SRC_NAME password: " SRC_PASS; echo; }
[[ -z $TGT_PASS ]] && { read -rsp "$TGT_NAME password: " TGT_PASS; echo; }

OUT_DIR=${OUT_DIR:-neo4j_compare_$(date +%Y%m%d_%H%M%S)}
mkdir -p "$OUT_DIR/raw"
ERR="$OUT_DIR/errors.log"; : > "$ERR"
TO=(); [[ -n $TIMEOUT ]] && TO=(timeout "$TIMEOUT")
export LC_ALL=C

# ------------------------------------------------------------------ Cypher building blocks
BT='`'
ident()  { local s=${1//$BT/$BT$BT}; printf '%s' "$BT$s$BT"; }
cy_str() { local s=${1//\\/\\\\}; s=${s//\'/\\\'}; printf "'%s'" "$s"; }

IGN="$(cy_str "$ORG_PROP"), $(cy_str "$VER_PROP"), $(cy_str "$KEY_PROP")"
IFS=',' read -ra _x <<< "$IGNORE_PROPS"
for p in "${_x[@]}"; do p=$(echo "$p" | xargs); [[ -n $p ]] && IGN+=", $(cy_str "$p")"; done

lbl() {  # sorted label set of a node, e.g. Breaker:OPEN
  echo "CASE WHEN size(labels($1)) = 0 THEN '<no label>' ELSE reduce(s = '', x IN COLLECT { UNWIND labels($1) AS l WITH l ORDER BY l RETURN l } | s + CASE s WHEN '' THEN '' ELSE ':' END + x) END"
}

fill() {  # replace placeholders in a query template; $2 = Cypher literal for the version
  local q=$1
  q=${q//__OP__/$(ident "$ORG_PROP")}; q=${q//__VP__/$(ident "$VER_PROP")}; q=${q//__KP__/$(ident "$KEY_PROP")}
  q=${q//__ORG__/$(cy_str "$ORG_ID")}; q=${q//__VER__/$2}; q=${q//__IGN__/[$IGN]}
  q=${q//__LBL_N__/$(lbl n)}; q=${q//__LBL_A__/$(lbl a)}; q=${q//__LBL_B__/$(lbl b)}
  printf '%s' "$q"
}

# Every query returns ONE string column called line:  key|value
read -r -d '' Q_NODES <<'EOF'
MATCH (n) WHERE n.__OP__ = __ORG__ AND n.__VP__ = __VER__
WITH __LBL_N__ AS labelSet, count(*) AS c
RETURN labelSet + '|' + toString(c) AS line;
EOF


read -r -d '' Q_NODE_PROPS <<'EOF'
MATCH (n) WHERE n.__OP__ = __ORG__ AND n.__VP__ = __VER__
WITH n, __LBL_N__ AS labelSet
UNWIND keys(n) AS p
WITH labelSet, p, replace(valueType(n[p]), ' NOT NULL', '') AS vt, count(*) AS c
RETURN 'NODE|' + labelSet + '|' + p + '|' + vt + '|' + toString(c) AS line;
EOF

read -r -d '' Q_RELS <<'EOF'
MATCH (a)-[r]->(b) WHERE a.__OP__ = __ORG__ AND a.__VP__ = __VER__
WITH __LBL_A__ AS labA, toUpper(type(r)) AS relType, __LBL_B__ AS labB, count(*) AS c
RETURN labA + '|' + relType + '|' + labB + '|' + toString(c) AS line;
EOF

read -r -d '' Q_REL_PROPS <<'EOF'
MATCH (a)-[r]->() WHERE a.__OP__ = __ORG__ AND a.__VP__ = __VER__
UNWIND keys(r) AS p
WITH toUpper(type(r)) AS t, p, replace(valueType(r[p]), ' NOT NULL', '') AS vt, count(*) AS c
RETURN 'RELATIONSHIP|' + t + '|' + p + '|' + vt + '|' + toString(c) AS line;
EOF

read -r -d '' Q_VALUES <<'EOF'
MATCH (n) WHERE n.__OP__ = __ORG__ AND n.__VP__ = __VER__ AND n.__KP__ IS NOT NULL
WITH n, toString(n.__KP__) AS id, __LBL_N__ AS labelSet
UNWIND ['<labels>'] + [k IN keys(n) WHERE NOT k IN __IGN__] AS p
WITH id, p, CASE
       WHEN p = '<labels>' THEN labelSet
       WHEN valueType(n[p]) STARTS WITH 'LIST' THEN '[' + reduce(s = '', x IN n[p] | s + CASE s WHEN '' THEN '' ELSE ', ' END + toString(x)) + ']'
       ELSE toString(n[p]) END AS v
RETURN id + '|' + p + '|v:' + replace(replace(replace(coalesce(v, ''), '\n', '\\n'), '\r', '\\r'), '\t', '\\t') AS line;
EOF

read -r -d '' Q_REL_DETAIL <<'EOF'
MATCH (a)-[r]->(b) WHERE a.__OP__ = __ORG__ AND a.__VP__ = __VER__ AND a.__KP__ IS NOT NULL AND b.__KP__ IS NOT NULL
WITH '(' + toString(a.__KP__) + ')-[:' + type(r) + ']->(' + toString(b.__KP__) + ')' AS k, count(*) AS c
RETURN k + '|' + toString(c) AS line;
EOF

# Detects bidirectional relationships: (A)-[r1]->(B) AND (B)-[r2]->(A) in the same version.
# Reports each canonical pair once (smaller mRID first) with both relationship types.
# In RDF import, this typically appears in -2 (post-switching) model versions where
# bus tie switches are closed, causing both BusbarSections to reference each other in the source RDF.
read -r -d '' Q_BIDIR_RELS <<'EOF'
MATCH (a)-[r1]->(b)-[r2]->(a)
WHERE a.__OP__ = __ORG__ AND a.__VP__ = __VER__
  AND a.__KP__ IS NOT NULL AND b.__KP__ IS NOT NULL
  AND toString(a.__KP__) < toString(b.__KP__)
WITH __LBL_A__ AS labA, toString(a.__KP__) AS mA,
     __LBL_B__ AS labB, toString(b.__KP__) AS mB,
     type(r1) AS t1, type(r2) AS t2, count(*) AS c
RETURN labA + '|' + mA + '|' + t1 + '|' + labB + '|' + mB + '|' + t2 + '|' + toString(c) AS line;
EOF

# ------------------------------------------------------------------ running queries
run_side() {  # side name query-template version outfile
  local side=$1 name=$2 tpl=$3 ver=$4 out=$5 uri user pass db
  if [[ $side == src ]]; then uri=$SRC_URI user=$SRC_USER pass=$SRC_PASS db=$SRC_DB
  else                        uri=$TGT_URI user=$TGT_USER pass=$TGT_PASS db=$TGT_DB; fi
  local args=(-a "$uri" -u "$user" --format plain); [[ -n $db ]] && args+=(-d "$db")
  fill "$tpl" "$(cy_str "$ver")" | NEO4J_PASSWORD="$pass" ${TO[@]+"${TO[@]}"} "$CYPHER_SHELL" "${args[@]}" \
      > "$out.raw" 2> "$out.err" || return 1
  # plain output: header "line", then one quoted string per row -> unquote + unescape
  awk 'NR == 1 && $0 == "line" { next }
       $0 == "NULL" || $0 == "null" || $0 == "" { next }
       { s = $0
         if (s ~ /^".*"$/) s = substr(s, 2, length(s) - 2)
         gsub(/\\\\/, "\001", s); gsub(/\\"/, "\"", s); gsub(/\001/, "\\\\", s)
         print s }' "$out.raw" > "$out"
}

run_both() {  # name template src-version tgt-version dir -> 0 ok / 1 failed
  local name=$1 tpl=$2 sv=$3 tv=$4 dir=$5 r1 r2
  printf '    %-24s' "$name"
  run_side src "$name" "$tpl" "$sv" "$dir/src_$name" & local p1=$!
  run_side tgt "$name" "$tpl" "$tv" "$dir/tgt_$name" & local p2=$!
  wait $p1; r1=$?; wait $p2; r2=$?
  if (( r1 || r2 )); then
    echo "FAILED"
    { echo "== $name ($sv / $tv)"
      (( r1 )) && sed "s/^/  [$SRC_NAME] /" "$dir/src_$name.err"
      (( r2 )) && sed "s/^/  [$TGT_NAME] /" "$dir/tgt_$name.err"; } >> "$ERR"
    return 1
  fi
  echo "ok"
}

# ------------------------------------------------------------------ comparing
# count files: "key|count" (key = everything before the last |)  ->  key TAB src TAB tgt  (empty = missing)
merge_counts() {
  awk 'function split_last(s) { i = match(s, /\|[^|]*$/); K = substr(s, 1, i - 1); V = substr(s, i + 1) }
       FNR == NR { split_last($0); A[K] = V; seen[K] = 1; next }
                 { split_last($0); B[K] = V; seen[K] = 1 }
       END { for (k in seen) print k "\t" ((k in A) ? A[k] : "") "\t" ((k in B) ? B[k] : "") }' "$1" "$2" | sort -t $'\t' -k1,1
}

# big files: "key|count" or "id|prop|v:value" -> sorted key TAB value, then join both sides, keep differences
to_tsv_last()  { awk '{ i = match($0, /\|[^|]*$/); print substr($0, 1, i - 1) "\t" substr($0, i + 1) }' "$1" | sort -t $'\t' -k1,1; }
to_tsv_two()   { awk '{ i = index($0, "|"); j = index(substr($0, i + 1), "|")
                        print substr($0, 1, i + j - 1) "\t" substr($0, i + j + 1) }' "$1" | sort -t $'\t' -k1,1; }
join_diff() { join -t $'\t' -a1 -a2 -e '<missing>' -o 0,1.2,2.2 "$1" "$2" | awk -F'\t' '$2 != $3'; }

CSV_AWK='function q(s) { if (s ~ /[",\r\n]/ || s ~ /^[ =+@-]/ && s !~ /^-?[0-9]+$/) { gsub(/"/, "\"\"", s); return "\"" s "\"" } return s }
function status(a, b) { if (a == "") return "ONLY_IN_" T; if (b == "") return "ONLY_IN_" S; return (a == b) ? "MATCH" : "MISMATCH" }
function prop_status(a, b,    an, bn) {
    # Finer-grained status for property count rows:
    #   BLANK_MISMATCH  — one side is 0 because the other stored blanks that we skip
    #   VALUE_MISMATCH  — both sides have real (non-zero) values that differ
    if (a == "" || a+0 == 0) return "ONLY_IN_" T
    if (b == "" || b+0 == 0) return "ONLY_IN_" S
    if (a+0 == b+0) return "MATCH"
    an = a+0; bn = b+0
    # If tgt (INT) count > src (DEV) count the gap is INT blank-string rows that DEV skipped
    if (bn > an) return "BLANK_MISMATCH"
    # If src (DEV) count > tgt (INT) count DEV has enriched/extra values INT never had
    return "VALUE_MISMATCH"
}'

# ------------------------------------------------------------------ auto-comment rules
# comment_for_nodes(labelSet, src, tgt, status) -> human-readable explanation string
# comment_for_rels(rel, src, tgt, status)       -> human-readable explanation string
# comment_for_props(entity, labelOrType, prop, dataType, src, tgt, status) -> explanation string
#
# Rules applied in order; first match wins.  Empty string = no comment needed.

COMMENT_AWK='
# ---- node comment rules ----
function comment_node(labels, src, tgt, st,    d) {
    if (st == "ONLY_IN_" S) return "Node group exists only in " S " — verify import type filter config"
    if (st == "ONLY_IN_" T) return "Node group exists only in " T " — verify import type filter config"
    if (st == "MISMATCH") {
        d = src - tgt; if (d < 0) d = -d
        if (d <= 5) return "Count differs by " d " — small gap; check if any nodes were skipped during import"
        return "Count mismatch (" S "=" src ", " T "=" tgt ") — check import filter or source data differences"
    }
    return ""
}


# ---- property comment rules ----
function comment_prop(entity, labels, prop, dtype, src, tgt, st,    side, d) {
    # 1. Vendor-namespace property: underscore form (caiso_x) OR dot form (caiso.Class.attr)
    if (prop ~ /^caiso[_.]/ || prop ~ /^spc[_.]/ || prop ~ /^rdfs[_.]/) {
        if (st == "MISMATCH")
            return "Vendor property: DEV stores as caiso_x (underscore), INT stored as caiso:x (colon) — key rename causes count difference"
        if (st ~ /^ONLY_IN_/) {
            side = (st == "ONLY_IN_" S) ? S : T
            return "Vendor property only in " side " — namespace separator changed from colon (INT) to underscore (DEV); other side used different key name"
        }
        return ""
    }
    # 2. Property only in INT — INT stored empty strings, DEV import skips blank values
    if (st == "ONLY_IN_" T)
        return "Property exists only in INT — INT (native POC) stored empty/blank values for this property; DEV import skips blank values"
    # 3. Property only in DEV
    if (st == "ONLY_IN_" S)
        return "Property exists only in DEV — may be a newly enriched or computed property not present in INT native POC"
    # 4. BLANK_MISMATCH — INT count > DEV count: INT stored blank strings, DEV skipped them
    if (st == "BLANK_MISMATCH") {
        d = tgt - src
        return "BLANK_MISMATCH: INT count (" tgt ") > DEV count (" src ") by " d \
               " — INT (native POC) stored empty/blank values for this property; DEV import skips blank values during Neo4j export. No action needed."
    }
    # 5. VALUE_MISMATCH — DEV count > INT count: DEV has enriched/computed values INT never had
    if (st == "VALUE_MISMATCH") {
        d = src - tgt
        return "VALUE_MISMATCH: DEV count (" src ") > INT count (" tgt ") by " d \
               " — DEV has enriched or computed values not present in INT native POC. Requires investigation to confirm enrichment source is correct."
    }
    # 6. Generic MISMATCH fallback (both non-zero, neither clearly blank-driven)
    if (st == "MISMATCH") {
        d = src - tgt; if (d < 0) d = -d
        return "MISMATCH: counts differ by " d " (" S "=" src ", " T "=" tgt \
               ") — investigate whether this is blank-value skipping or a genuine data difference"
    }
    return ""
}'

header() { [[ -s $1 ]] || echo "$2" > "$1"; }

NODES_CSV="$OUT_DIR/nodes.csv"; RELS_CSV="$OUT_DIR/relationships.csv"; PROPS_CSV="$OUT_DIR/properties.csv"
VALS_CSV="$OUT_DIR/property_values.csv"; RDET_CSV="$OUT_DIR/relationship_details.csv"
BIDIR_CSV="$OUT_DIR/bidirectional_relationships.csv"; SUM_CSV="$OUT_DIR/summary.csv"
header "$NODES_CSV" "Version,Node Labels,$SRC_NAME Count,$TGT_NAME Count,Difference ($SRC_NAME - $TGT_NAME),Status,Comment"
header "$RELS_CSV"  "Version,From Labels,Relationship Type,To Labels,$SRC_NAME Count,$TGT_NAME Count,Difference ($SRC_NAME - $TGT_NAME),Status,Note"
header "$PROPS_CSV" "Version,Entity,Labels / Type,Property,Data Type,$SRC_NAME Count,$TGT_NAME Count,Difference ($SRC_NAME - $TGT_NAME),Status,Comment"
header "$BIDIR_CSV" "Version,Database,Node A Labels,Node A mRID,Rel A->B,Node B Labels,Node B mRID,Rel B->A,Pair Count,Note"
header "$SUM_CSV"   "Version,Check,$SRC_NAME Total,$TGT_NAME Total,Rows Compared,Rows Different,Result"
if (( COMPARE_VALUES )); then
  header "$VALS_CSV" "Version,$KEY_PROP,Property,$SRC_NAME Value,$TGT_NAME Value,Status"
  header "$RDET_CSV" "Version,Relationship ($KEY_PROP),$SRC_NAME Count,$TGT_NAME Count,Status"
fi

# Relationship type normalisation note: both sides use toUpper(type(r)) so "UC_To" == "UC_TO".
# Relationship count report (kind=rels) uses the same merge_counts as nodes.
rels_report() {  # version merged-file -> appends to RELS_CSV, prints summary line
  local ver=$1 merged=$2
  awk -F'\t' -v V="$ver" -v S="$SRC_NAME" -v T="$TGT_NAME" -v csv="$RELS_CSV" -v sum="$SUM_CSV" \
      "$CSV_AWK"'
    { a = $2; b = $3; d = (a=="" ? 0 : a) - (b=="" ? 0 : b)
      n++; ta += (a=="" ? 0 : a); tb += (b=="" ? 0 : b)
      st = status(a, b)
      if (st != "MATCH") bad++
      # key format: labA|relType|labB
      split($1, f, "|")
      note = ""
      if (st == "ONLY_IN_" S) note = "Relationship type exists only in " S " — verify import or export filter"
      if (st == "ONLY_IN_" T) note = "Relationship type exists only in " T " — verify import or export filter"
      if (st == "MISMATCH")   note = "Count differs (" S "=" a ", " T "=" b ") — check for missing or extra relationships"
      print q(V) "," q(f[1]) "," q(f[2]) "," q(f[3]) "," a "," b "," d "," st "," q(note) >> csv
    }
    END {
      print q(V) ",Relationships," ta "," tb "," n+0 "," bad+0 "," (bad ? "MISMATCH" : "MATCH") >> sum
      printf "      %-22s %s=%d  %s=%d  (%d of %d rows different)\n", "Relationships", S, ta, T, tb, bad, n
    }' "$merged"
}

count_report() {  # version merged-file csv kind   (kind: nodes|rels|props) -> appends rows, prints summary line
  local ver=$1 merged=$2 csv=$3 kind=$4
  awk -F'\t' -v V="$ver" -v S="$SRC_NAME" -v T="$TGT_NAME" -v kind="$kind" -v sum="$SUM_CSV" -v csv="$csv" \
      "$CSV_AWK $COMMENT_AWK"'
    { a = $2; b = $3; d = (a == "" ? 0 : a) - (b == "" ? 0 : b)
      n++
      if (kind == "nodes") {
        st = status(a, b)
        if (st != "MATCH") bad++
        cmt = comment_node($1, a+0, b+0, st)
        print q(V) "," q($1) "," a "," b "," d "," st "," q(cmt) >> csv
        ta += a; tb += b
      } else if (kind == "props") {
        st = prop_status(a, b)
        if (st != "MATCH") bad++
        split($1, f, "|")
        cmt = comment_prop(f[1], f[2], f[3], f[4], a+0, b+0, st)
        print q(V) "," f[1] "," q(f[2]) "," q(f[3]) "," f[4] "," a "," b "," d "," st "," q(cmt) >> csv
      }
    }
    END {
      label = (kind == "nodes") ? "Node counts" : "Properties"
      if (kind != "props") print q(V) ",TOTAL," ta "," tb "," ta - tb "," ((ta == tb && !bad) ? "MATCH" : "MISMATCH") "," >> csv
      print q(V) "," label "," (kind == "props" ? "" : ta) "," (kind == "props" ? "" : tb) "," n + 0 "," bad + 0 "," (bad ? "MISMATCH" : "MATCH") >> sum
      if (kind == "props") printf "      %-22s %d rows, %d different\n", label, n, bad
      else printf "      %-22s %s=%d  %s=%d  difference=%d  (%d of %d rows different)\n", label, S, ta, T, tb, ta - tb, bad, n
    }' "$merged"
}

# ------------------------------------------------------------------ main loop
echo "$SRC_NAME: $SRC_URI ${SRC_DB:+db=$SRC_DB}"
echo "$TGT_NAME: $TGT_URI ${TGT_DB:+db=$TGT_DB}"
echo "orgId: $ORG_ID"
FAILED=0
idx=0
for entry in "${VERSIONS[@]}"; do
  idx=$((idx + 1))
  if [[ $entry == *=* ]]; then SV=${entry%%=*}; TV=${entry#*=}; else SV=$entry; TV=$entry; fi
  VLABEL=$([[ $SV == "$TV" ]] && echo "$SV" || echo "$SV vs $TV")
  D="$OUT_DIR/raw/v$idx"; mkdir -p "$D"
  echo; echo "== Version $VLABEL"

  if run_both nodes "$Q_NODES" "$SV" "$TV" "$D"; then
    merge_counts "$D/src_nodes" "$D/tgt_nodes" > "$D/nodes.tsv"
  else FAILED=1; fi
  if run_both rels "$Q_RELS" "$SV" "$TV" "$D"; then
    merge_counts "$D/src_rels" "$D/tgt_rels" > "$D/rels.tsv"
  else FAILED=1; fi
  props_ok=1
  run_both node_properties "$Q_NODE_PROPS" "$SV" "$TV" "$D" || { props_ok=0; FAILED=1; }
  run_both rel_properties  "$Q_REL_PROPS"  "$SV" "$TV" "$D" || { props_ok=0; FAILED=1; }
  if (( props_ok )); then
    cat "$D/src_node_properties" "$D/src_rel_properties" > "$D/src_props"
    cat "$D/tgt_node_properties" "$D/tgt_rel_properties" > "$D/tgt_props"
    merge_counts "$D/src_props" "$D/tgt_props" > "$D/props.tsv"
  fi

  vals_ok=0
  if (( COMPARE_VALUES )); then
    vals_ok=1
    if run_both property_values "$Q_VALUES" "$SV" "$TV" "$D"; then
      to_tsv_two "$D/src_property_values" > "$D/src_vals.tsv"; to_tsv_two "$D/tgt_property_values" > "$D/tgt_vals.tsv"
      join_diff "$D/src_vals.tsv" "$D/tgt_vals.tsv" > "$D/vals.diff"
    else vals_ok=0; FAILED=1; fi
    if run_both relationship_details "$Q_REL_DETAIL" "$SV" "$TV" "$D"; then
      to_tsv_last "$D/src_relationship_details" > "$D/src_rdet.tsv"; to_tsv_last "$D/tgt_relationship_details" > "$D/tgt_rdet.tsv"
      join_diff "$D/src_rdet.tsv" "$D/tgt_rdet.tsv" > "$D/rdet.diff"
    else vals_ok=0; FAILED=1; fi
  fi

  echo "    results:"
  [[ -f $D/nodes.tsv ]] && count_report "$VLABEL" "$D/nodes.tsv" "$NODES_CSV" nodes
  [[ -f $D/rels.tsv  ]] && rels_report  "$VLABEL" "$D/rels.tsv"
  [[ -f $D/props.tsv ]] && count_report "$VLABEL" "$D/props.tsv" "$PROPS_CSV" props

  if [[ -f $D/vals.diff ]]; then
    awk -F'\t' -v V="$VLABEL" -v S="$SRC_NAME" -v T="$TGT_NAME" -v csv="$VALS_CSV" "$CSV_AWK"'
      { i = index($1, "|"); id = substr($1, 1, i - 1); p = substr($1, i + 1)
        a = $2; b = $3; sub(/^v:/, "", a); sub(/^v:/, "", b)
        st = ($2 == "<missing>") ? "ONLY_IN_" T : ($3 == "<missing>") ? "ONLY_IN_" S : "MISMATCH"
        if (p == "<labels>") { p = "<node labels>"; if (st != "MISMATCH") st = (st == "ONLY_IN_" S) ? "NODE_ONLY_IN_" S : "NODE_ONLY_IN_" T }
        print q(V) "," q(id) "," q(p) "," q(a) "," q(b) "," st >> csv; n++
        if (st ~ /^NODE_ONLY/) nodes++ }
      END { printf "      %-22s %d differences (%d nodes exist on one side only)\n", "Property values", n, nodes }' "$D/vals.diff"
    nv=$(wc -l < "$D/vals.diff"); tot=$(wc -l < "$D/src_vals.tsv")
    echo "$VLABEL,Property values,$tot,$(wc -l < "$D/tgt_vals.tsv"),,$nv,$([[ $nv -eq 0 ]] && echo MATCH || echo MISMATCH)" >> "$SUM_CSV"
  fi
  if [[ -f $D/rdet.diff ]]; then
    awk -F'\t' -v V="$VLABEL" -v S="$SRC_NAME" -v T="$TGT_NAME" -v csv="$RDET_CSV" "$CSV_AWK"'
      { a = ($2 == "<missing>") ? "" : $2; b = ($3 == "<missing>") ? "" : $3
        print q(V) "," q($1) "," a "," b "," status(a, b) >> csv; n++ }
      END { printf "      %-22s %d differences\n", "Relationships by mRID", n }' "$D/rdet.diff"
    nr=$(wc -l < "$D/rdet.diff")
    echo "$VLABEL,Relationships by $KEY_PROP,$(wc -l < "$D/src_rdet.tsv"),$(wc -l < "$D/tgt_rdet.tsv"),,$nr,$([[ $nr -eq 0 ]] && echo MATCH || echo MISMATCH)" >> "$SUM_CSV"
  fi

  # ---- bidirectional relationship check (runs always, both sides independently) ----
  # Each side is checked separately: bidirectional pairs may exist on one side but not the other.
  bidir_total=0
  for side_name in "$SRC_NAME" "$TGT_NAME"; do
    if [[ $side_name == "$SRC_NAME" ]]; then side_key=src; sv_ver=$SV; else side_key=tgt; sv_ver=$TV; fi
    bfile="$D/bidir_${side_name}"
    if run_side "$side_key" "bidir_$side_name" "$Q_BIDIR_RELS" "$sv_ver" "$bfile" 2>/dev/null; then
      bc_lines=$(wc -l < "$bfile" 2>/dev/null || echo 0)
      if [[ $bc_lines -gt 0 ]]; then
        bidir_total=$((bidir_total + bc_lines))
        # Determine note: -2 versions are expected (closed bus tie), others need investigation
        if [[ $sv_ver == *-2 ]]; then
          note="OK — This is a switching model version (-2). When a bus tie switch is closed, two busbars become connected to each other, so each one points to the other. This two-way link is intentional and correct."
        else
          note="REVIEW NEEDED — Two nodes point to each other in both directions, which is unusual in a normal (non-switching) model version. This may indicate a data error in the source file. Please investigate."
        fi
        awk -F'|' -v V="$VLABEL" -v DB="$side_name" -v note="$note" \
            'function q(s) { if (s ~ /[",\r\n]/) { gsub(/"/, "\"\"", s); return "\"" s "\"" } return s }
             { print q(V) "," q(DB) "," q($1) "," q($2) "," q($3) "," q($4) "," q($5) "," q($6) "," $7 "," q(note) }' \
            "$bfile" >> "$BIDIR_CSV"
      fi
      printf '      %-24s %s: %d bidirectional pair(s)\n' "Bidirectional rels" "$side_name" "$bc_lines"
    else
      printf '      %-24s %s: query failed (see errors.log)\n' "Bidirectional rels" "$side_name"
    fi
  done
  # Summary row: flag WARN if any bidirectional pairs found in non-(-2) versions; INFO for -2
  if [[ $bidir_total -gt 0 ]]; then
    # Check if ALL versions in this entry end in -2
    if [[ $SV == *-2 && $TV == *-2 ]]; then
      bidir_result="BIDIR_EXPECTED"
    else
      bidir_result="BIDIR_UNEXPECTED"
    fi
  else
    bidir_result="MATCH"
  fi
  echo "$VLABEL,Bidirectional relationships,,,,$bidir_total,$bidir_result" >> "$SUM_CSV"
done

echo
echo "CSV files in $OUT_DIR/:"
for f in nodes relationships properties property_values relationship_details bidirectional_relationships summary; do
  [[ -f $OUT_DIR/$f.csv ]] && echo "  $f.csv"
done
(( FAILED )) && { echo "Some queries failed - see $ERR"; exit 2; }
grep -qE ',(MISMATCH|BLANK_MISMATCH|VALUE_MISMATCH|BIDIR_UNEXPECTED)$' "$SUM_CSV" && exit 1
# Note: "Relationships" summary rows also use MISMATCH — already caught by the pattern above.
exit 0
