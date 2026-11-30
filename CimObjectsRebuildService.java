package com.cim.service;

import com.cim.model.mongo.CimObjectRecord;
import com.cim.model.mongo.RawCimObject;
import com.cim.repository.CimObjectRecordRepository;
import com.cim.repository.ValidationJobRepository;
import org.bson.Document;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.*;

// Vendor namespace prefixes — stripped from attribute/reference keys during rebuild
// (same set as ImportService, kept here to avoid cross-service coupling)
// Update both places if new vendor namespaces are added.

/**
 * Rebuilds cim_objects from raw_objects, re-applying the full enrichment pipeline:
 *
 *   1. CIM type filter  — same as initial import
 *   2. Namespace filtering — enabled/disabled namespaces per org
 *   3. Vendor prefix stripping — "caiso_X" → "X" in attribute/reference keys
 *   4. Path validation — INVALID_PATH issues logged to pathIssues
 *   5. CIM enrichment — nominalVoltage, substationMrid/Name, SGR, GR via CimEnrichmentService
 *
 * WHY:
 *   When ImportService logic changes (namespace stripping, enrichment, type filter),
 *   existing cim_objects from past imports are stale. This service rebuilds them
 *   without re-parsing the original source file.
 *
 * raw_objects are NEVER modified — they are the permanent source of truth.
 */
@Service
public class CimObjectsRebuildService {

    private static final Logger log = LoggerFactory.getLogger(CimObjectsRebuildService.class);
    private static final int BATCH = 500;

    // Reuse the same vendor prefix set defined in ImportService (package-visible)
    private static final Set<String> VENDOR_PREFIXES = ImportService.VENDOR_PREFIXES;

    private final MongoTemplate              mongo;
    private final CimTypeFilterService       filterService;
    private final ValidationJobRepository    jobRepo;
    private final CimObjectRecordRepository  objectRepo;
    private final ImportService              importService;
    private final CimEnrichmentService       enrichmentService;
    private final NamespaceService           namespaceService;

    public CimObjectsRebuildService(MongoTemplate mongo,
                                     CimTypeFilterService filterService,
                                     ValidationJobRepository jobRepo,
                                     CimObjectRecordRepository objectRepo,
                                     ImportService importService,
                                     CimEnrichmentService enrichmentService,
                                     NamespaceService namespaceService) {
        this.mongo             = mongo;
        this.filterService     = filterService;
        this.jobRepo           = jobRepo;
        this.objectRepo        = objectRepo;
        this.importService     = importService;
        this.enrichmentService = enrichmentService;
        this.namespaceService  = namespaceService;
    }

    // ── Rebuild by jobId ──────────────────────────────────────────────────

    public RebuildResult rebuildByJobId(String jobId) {
        com.cim.model.mongo.ValidationJob job = jobRepo.findByJobId(jobId)
                .orElseThrow(() -> new IllegalArgumentException("Job not found: " + jobId));
        return rebuild(jobId, job.getOrgId(),
                "jobId=" + jobId + " orgId=" + job.getOrgId());
    }

    // ── Rebuild by orgId + networkVersion ─────────────────────────────────

    public List<RebuildResult> rebuildByOrgAndVersion(String orgId, String version) {
        // Find all jobIds matching org + version
        Query q = new Query(Criteria.where("orgId").is(orgId)
                .and("networkVersion").is(version));
        q.fields().include("jobId");
        List<Document> jobs = mongo.find(q, Document.class, "validation_jobs");
        if (jobs.isEmpty())
            throw new IllegalArgumentException(
                    "No jobs found for orgId=" + orgId + " version=" + version);

        List<RebuildResult> results = new ArrayList<>();
        for (Document j : jobs) {
            String jId = j.getString("jobId");
            try {
                results.add(rebuild(jId, orgId,
                        "orgId=" + orgId + " version=" + version + " jobId=" + jId));
            } catch (Exception e) {
                log.error("Rebuild failed for jobId={}: {}", jId, e.getMessage());
                results.add(new RebuildResult(jId, orgId, version, 0, 0, -1, 0,
                        "FAILED: " + e.getMessage()));
            }
        }
        return results;
    }

    // ── Core rebuild logic ────────────────────────────────────────────────

    private RebuildResult rebuild(String jobId, String orgId, String context) {
        log.info("Rebuild cim_objects: {}", context);
        Instant start = Instant.now();

        // Step 1: Load current filter + namespace cache for this org/job
        Set<String> allowedTypes = filterService.getAllowedTypes(orgId);
        log.info("Rebuild filter: {} types for orgId={} (empty=no filter)",
                allowedTypes.size(), orgId);
        namespaceService.loadForJob(jobId, orgId);

        // Step 2: Delete existing cim_objects for this job
        Query deleteQ = new Query(Criteria.where("jobId").is(jobId));
        long deleted = mongo.remove(deleteQ, "cim_objects").getDeletedCount();
        log.info("Rebuild: deleted {} existing cim_objects for jobId={}", deleted, jobId);

        // Step 3: Re-read raw_objects, apply full pipeline, write cim_objects
        // Pipeline matches ImportService:
        //   a) CIM type filter
        //   b) Namespace filtering (enabled/disabled per org)
        //   c) Vendor prefix stripping ("caiso_X" → "X")
        //   d) Path validation → pathIssues
        long rawCount = 0, cimCount = 0;
        String lastId = null;
        List<CimObjectRecord> writeBatch = new ArrayList<>(BATCH);

        try {
            while (true) {
                Query rawQ = new Query(Criteria.where("jobId").is(jobId));
                if (lastId != null)
                    rawQ.addCriteria(Criteria.where("_id").gt(
                            new org.bson.types.ObjectId(lastId)));
                rawQ.limit(BATCH);
                rawQ.with(org.springframework.data.domain.Sort.by("_id"));

                List<Document> rawBatch = mongo.find(rawQ, Document.class, "raw_objects");
                if (rawBatch.isEmpty()) break;

                lastId = rawBatch.get(rawBatch.size() - 1)
                        .getObjectId("_id").toHexString();

                for (Document raw : rawBatch) {
                    rawCount++;
                    String cimType = raw.getString("cimType");

                    // a) CIM type filter
                    if (!filterService.isAllowed(cimType, allowedTypes)) continue;

                    // b–d) Delegate to ImportService.toRecord() for namespace filtering,
                    //      vendor prefix stripping, path validation, category, isRequired
                    CimObjectRecord rec = importService.toRecordFromRaw(raw, jobId, orgId);
                    if (rec != null) {
                        writeBatch.add(rec);
                        cimCount++;
                    }

                    if (writeBatch.size() >= BATCH) {
                        objectRepo.saveAll(new ArrayList<>(writeBatch));
                        writeBatch.clear();
                    }
                }
            }
            // Final batch
            if (!writeBatch.isEmpty()) objectRepo.saveAll(writeBatch);

        } finally {
            namespaceService.clearAfterJob(jobId);
        }

        log.info("Rebuild phase 1 complete: jobId={} rawRead={} cimWritten={}", jobId, rawCount, cimCount);

        // Step 4: CIM Enrichment — nominalVoltage, substationMrid/Name, SGR, GR
        // Same call as ImportService Phase 3 — skipped automatically for non-enabled orgs
        Instant enrichStart = Instant.now();
        long enrichedCount = enrichmentService.enrich(jobId, orgId); // -1 = skipped
        if (enrichedCount >= 0)
            log.info("Rebuild enrichment complete: jobId={} enriched={}", jobId, enrichedCount);

        long durationMs = Instant.now().toEpochMilli() - start.toEpochMilli();
        log.info("Rebuild complete: jobId={} rawRead={} cimWritten={} enriched={} in {}ms",
                jobId, rawCount, cimCount, enrichedCount, durationMs);

        // Step 5: Update validation_jobs record
        org.springframework.data.mongodb.core.query.Update u =
                new org.springframework.data.mongodb.core.query.Update()
                        .set("totalObjects", (int) cimCount)
                        .set("lastRebuildAt", Instant.now())
                        .push("phaseHistory",
                                buildRebuildPhase(start, cimCount, allowedTypes.size(), enrichedCount));
        mongo.updateFirst(new Query(Criteria.where("jobId").is(jobId)), u, "validation_jobs");

        String version = jobRepo.findByJobId(jobId)
                .map(j -> j.getNetworkVersion()).orElse("unknown");
        return new RebuildResult(jobId, orgId, version,
                rawCount, cimCount, enrichedCount, durationMs, "COMPLETED");
    }

    private com.cim.model.mongo.PhaseRecord buildRebuildPhase(
            Instant start, long count, int filterSize, long enrichedCount) {
        String enrichNote = enrichedCount < 0
                ? "Enrichment skipped (org not enabled)."
                : String.format("%,d objects enriched (nominalVoltage + substation + SGR + GR).", enrichedCount);
        return new com.cim.model.mongo.PhaseRecord(
            "CIM_OBJECTS_REBUILD",
            start, Instant.now(), count, "COMPLETED", null,
            String.format("Rebuilt cim_objects: %,d documents written from raw_objects. " +
                          "Filter: %s types. Namespace stripping + path validation applied. %s",
                    count,
                    filterSize == 0 ? "none (all types)" : filterSize,
                    enrichNote));
    }

    // ── Result DTO ────────────────────────────────────────────────────────

    public static class RebuildResult {
        public final String jobId;
        public final String orgId;
        public final String networkVersion;
        public final long   rawObjectsRead;
        public final long   cimObjectsWritten;
        public final long   enrichedObjects;   // -1 = enrichment skipped for this org
        public final long   durationMs;
        public final String status;

        public RebuildResult(String jobId, String orgId, String networkVersion,
                              long rawRead, long cimWritten, long enriched,
                              long durationMs, String status) {
            this.jobId             = jobId;
            this.orgId             = orgId;
            this.networkVersion    = networkVersion;
            this.rawObjectsRead    = rawRead;
            this.cimObjectsWritten = cimWritten;
            this.enrichedObjects   = enriched;
            this.durationMs        = durationMs;
            this.status            = status;
        }
    }
}
