package com.cim.service;

import com.cim.service.CimTypeFilterService;

import com.cim.model.cim.CIMObject;
import com.cim.model.mongo.CimObjectRecord;
import com.cim.model.mongo.StageTimings;
import com.cim.model.mongo.ValidationJob;
import com.cim.repository.CimObjectRecordRepository;
import com.cim.repository.RawCimObjectRepository;
import com.cim.model.mongo.RawCimObject;
import com.cim.repository.ValidationJobRepository;
import com.cim.streaming.ProgressTracker;
import com.cim.streaming.StreamingRdfXmlParser;
import com.cim.streaming.StreamingReferenceResolver;
import com.cim.util.MapKeySanitizer;
import com.cim.validation.registry.CIMHierarchyRegistry;
import com.cim.model.mongo.Neo4jExportConfig;
import com.cim.model.mongo.ExportRequest;
import com.cim.model.mongo.ExportRequest.ExportMode;
import com.cim.repository.Neo4jExportConfigRepository;
import com.cim.validation.registry.PathValidationResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;

import java.io.*;
import java.nio.file.*;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;

/**
 * Core import pipeline: parse → path-validate → save → resolve-references
 *
 * Enhancements in this version:
 *   REQ #1: orgId stored on every CimObjectRecord and ValidationJob
 *   REQ #2: Namespace filtering — only store attributes from enabled namespaces
 *   REQ #3: Disabled namespace attributes logged as UNKNOWN_NAMESPACE in pathIssues
 *   REQ #5: percentSaved fix — uses totalObjectsInFile for accurate percentage
 *   REQ #6: Per-stage timings stored on ValidationJob.stageTimings
 */
@Service
public class ImportService {

    private static final Logger log = LoggerFactory.getLogger(ImportService.class);

    // Vendor namespace prefixes stripped from attribute/reference keys before storage.
    // Keys like "caiso_Equipment_emsFlag" → "Equipment_emsFlag" in cim_objects.
    // Update this set if new vendor namespaces are onboarded.
    static final Set<String> VENDOR_PREFIXES = Set.of("caiso", "spc", "rdfs", "rdf", "owl");

    @Value("${cim.streaming.chunk-size:500}")  private int chunkSize;
    @Value("${cim.streaming.log-every:10000}") private int logEvery;
    @Value("${cim.upload.temp-dir:/tmp/cim-uploads}") private String tempDir;

    private final StreamingRdfXmlParser      rdfParser;
    private final StreamingReferenceResolver refResolver;
    private final CimObjectRecordRepository  objectRepo;
    private final RawCimObjectRepository     rawRepo;
    private final ValidationJobRepository    jobRepo;
    private final CIMHierarchyRegistry       registry;
    private final NamespaceService             namespaceService;
    private final Neo4jExportService           neo4jExportService;
    private final Neo4jExportConfigRepository  exportConfigRepo;
    private final org.springframework.data.mongodb.core.MongoTemplate mongo;
    private final CimTypeFilterService   cimTypeFilter;
    private final CimEnrichmentService enrichmentService;

    private final Map<String, ProgressTracker> trackers = new ConcurrentHashMap<>();

    public ImportService(StreamingRdfXmlParser rdfParser,
                          com.cim.streaming.StreamingMilsoftCsvParser milsoftParser,
                          StreamingReferenceResolver refResolver,
                          CimObjectRecordRepository objectRepo,
                          RawCimObjectRepository rawRepo,
                          ValidationJobRepository jobRepo,
                          CIMHierarchyRegistry registry,
                          NamespaceService namespaceService,
                          Neo4jExportService neo4jExportService,
                          Neo4jExportConfigRepository exportConfigRepo,
                          org.springframework.data.mongodb.core.MongoTemplate mongo,
                          CimTypeFilterService cimTypeFilter,
                          CimEnrichmentService enrichmentService) {
        this.rdfParser          = rdfParser;
        this.milsoftParser      = milsoftParser;
        this.refResolver        = refResolver;
        this.objectRepo         = objectRepo;
        this.rawRepo            = rawRepo;
        this.jobRepo            = jobRepo;
        this.registry           = registry;
        this.namespaceService   = namespaceService;
        this.neo4jExportService = neo4jExportService;
        this.exportConfigRepo   = exportConfigRepo;
        this.mongo              = mongo;
        this.cimTypeFilter      = cimTypeFilter;
        this.enrichmentService  = enrichmentService;
    }

    /**
     * Appends a PhaseRecord to ValidationJob.phaseHistory via atomic
     * MongoDB $push — does not require reading the document first.
     * Called immediately after each import phase completes (or fails).
     *
     * This gives crash-recovery visibility and multi-node consistency:
     * any node querying GET /jobs/{jobId} sees the latest completed
     * phase + duration, even while the import is still running elsewhere.
     */
    /**
     * Writes live progress to MongoDB validation_jobs document.
     * Any cluster node can read this — not limited to the processing node.
     * Called periodically during parsing (every logEvery objects) and at
     * each stage transition.
     */
    private void updateProgress(String jobId, String stage, long parsed,
                                 long saved, int percent, String detail) {
        try {
            org.springframework.data.mongodb.core.query.Query q =
                    new org.springframework.data.mongodb.core.query.Query(
                            org.springframework.data.mongodb.core.query.Criteria
                                    .where("jobId").is(jobId));
            org.springframework.data.mongodb.core.query.Update u =
                    new org.springframework.data.mongodb.core.query.Update()
                            .set("progressStage",   stage)
                            .set("progressParsed",  parsed)
                            .set("progressSaved",   saved)
                            .set("progressPercent", percent)
                            .set("progressDetail",  detail)
                            .set("progressError",   null);
            mongo.updateFirst(q, u, "validation_jobs");
        } catch (Exception e) {
            log.debug("updateProgress failed (non-fatal): {}", e.getMessage());
        }
    }

    private void recordPhase(String jobId, String phase,
                              Instant startedAt, Instant completedAt,
                              long objectsProcessed, String status,
                              String errorMessage, String description) {
        try {
            com.cim.model.mongo.PhaseRecord record = new com.cim.model.mongo.PhaseRecord(
                    phase, startedAt, completedAt, objectsProcessed, status,
                    errorMessage, description);
            org.springframework.data.mongodb.core.query.Query q =
                    new org.springframework.data.mongodb.core.query.Query(
                            org.springframework.data.mongodb.core.query.Criteria
                                    .where("jobId").is(jobId));
            org.springframework.data.mongodb.core.query.Update u =
                    new org.springframework.data.mongodb.core.query.Update()
                            .push("phaseHistory", record);
            mongo.updateFirst(q, u, "validation_jobs");
            log.debug("Phase recorded: job={} phase={} status={} duration={}",
                    jobId, phase, status, record.getDurationFormatted());
        } catch (Exception e) {
            // Phase history is an audit/visibility enhancement, not critical
            // to the import succeeding — never let this break the import.
            log.warn("recordPhase failed (non-fatal): job={} phase={} error={}",
                    jobId, phase, e.getMessage());
        }
    }

    // ── Synchronous (≤50MB) ───────────────────────────────────────────────

    /**
     * Cleans up partial data from a failed import so re-import starts fresh.
     * Deletes cim_objects and raw_objects for the given jobId.
     * Called automatically when re-importing a job that previously failed.
     *
     * Issue: Without this, re-importing a failed job would accumulate duplicate
     * documents in cim_objects/raw_objects because the parser inserts new docs
     * without checking for existing ones with the same rdfId+jobId.
     */
    public void cleanupFailedJob(String jobId) {
        try {
            org.springframework.data.mongodb.core.query.Query q =
                    new org.springframework.data.mongodb.core.query.Query(
                            org.springframework.data.mongodb.core.query.Criteria
                                    .where("jobId").is(jobId));
            long cimDeleted = mongo.remove(q, "cim_objects").getDeletedCount();
            long rawDeleted = mongo.remove(q, "raw_objects").getDeletedCount();
            log.info("cleanupFailedJob: jobId={} cim_objects={} raw_objects={} deleted",
                    jobId, cimDeleted, rawDeleted);
            // Reset progress fields and status to PENDING
            org.springframework.data.mongodb.core.query.Update u =
                    new org.springframework.data.mongodb.core.query.Update()
                            .set("status",          "PENDING")
                            .set("progressStage",   null)
                            .set("progressParsed",  null)
                            .set("progressSaved",   null)
                            .set("progressPercent", null)
                            .set("progressDetail",  null)
                            .set("progressError",   null)
                            .set("totalObjects",    0)
                            .set("errorMessage",    null);
            mongo.updateFirst(q, u, "validation_jobs");
        } catch (Exception e) {
            log.warn("cleanupFailedJob failed: jobId={} error={}", jobId, e.getMessage());
        }
    }

    public void processAndResolve(InputStream in, String fileName,
                                   String format, String jobId,
                                   String version, String orgId) throws Exception {
        processAndResolve(in, fileName, format, jobId, version, orgId, null);
    }

    public void processAndResolve(InputStream in, String fileName,
                                   String format, String jobId,
                                   String version, String orgId,
                                   String neo4jConfigId) throws Exception {
        ProgressTracker p = new ProgressTracker(jobId, logEvery);
        trackers.put(jobId, p);
        // Load namespace cache fresh from MongoDB for this job (cluster-safe)
        namespaceService.loadForJob(jobId, orgId);
        try {
            run(in, fileName, format, jobId, version, orgId, true, neo4jConfigId, p);
        } finally {
            // Always clear — success or failure — prevents stale data
            namespaceService.clearAfterJob(jobId);
            trackers.remove(jobId);
        }
    }

    // ── Async (>50MB) ─────────────────────────────────────────────────────

    // Thread-local path used by runWithPath() to signal run() to skip saveToDisk.
    // Set before calling run(), cleared in finally. One value per thread.
    private static final ThreadLocal<java.nio.file.Path> _preExistingPath = new ThreadLocal<>();

    /**
     * Import directly from a server-side file path — NO temp file created.
     *
     * Unlike processAndResolve(InputStream), this method reads directly from
     * the given filePath. This avoids the unnecessary disk copy that saveToDisk()
     * performs when the file is already on the server.
     *
     * Used by POST /api/import (filePath) for both sync and async cases.
     * The async case (processAndResolveAsync(filePath)) already does this —
     * this sync overload completes the pattern.
     */
    public void processAndResolveFromPath(String filePath, String fileName,
                                           String format, String jobId,
                                           String version, String orgId,
                                           boolean exportToNeo4j) throws Exception {
        processAndResolveFromPath(filePath, fileName, format, jobId, version, orgId,
                exportToNeo4j, null);
    }

    /**
     * @param neo4jConfigId Optional MongoDB _id of the Neo4jExportConfig to use
     *                      for auto-export. When null, the most recently updated
     *                      active config for orgId is chosen automatically.
     */
    public void processAndResolveFromPath(String filePath, String fileName,
                                           String format, String jobId,
                                           String version, String orgId,
                                           boolean exportToNeo4j,
                                           String neo4jConfigId) throws Exception {
        processAndResolveFromPath(filePath, fileName, format, jobId, version, orgId,
                exportToNeo4j, neo4jConfigId, null, null, null);
    }

    /**
     * Full overload supporting explicit per-variant Neo4j version labels.
     *
     * @param neo4jConfigId        Optional config id (auto-select when null).
     * @param fullVersion          Neo4j version label for FULL variant, or null to skip.
     * @param sanitisedVersion     Neo4j version label for SANITISED variant, or null to skip.
     * @param rationalisedVersion  Neo4j version label for RATIONALISED variant, or null to skip.
     *
     * When any version label is non-null, the standard auto-export config lookup is bypassed
     * and version-type-driven export is used directly.
     */
    public void processAndResolveFromPath(String filePath, String fileName,
                                           String format, String jobId,
                                           String version, String orgId,
                                           boolean exportToNeo4j,
                                           String neo4jConfigId,
                                           String fullVersion,
                                           String sanitisedVersion,
                                           String rationalisedVersion) throws Exception {
        ProgressTracker p = new ProgressTracker(jobId, logEvery);
        trackers.put(jobId, p);
        namespaceService.loadForJob(jobId, orgId);
        try {
            // Set thread-local so run() skips saveToDisk()
            _preExistingPath.set(Paths.get(filePath));
            run(java.io.InputStream.nullInputStream(), fileName, format,
                    jobId, version, orgId, exportToNeo4j, neo4jConfigId,
                    fullVersion, sanitisedVersion, rationalisedVersion, p);
        } finally {
            _preExistingPath.remove(); // always clear
            namespaceService.clearAfterJob(jobId);
            trackers.remove(jobId);
        }
    }

    @Async
    /**
     * Async import that opens its OWN FileInputStream on the async thread.
     * This fixes WstxEOFException: when the controller passes an InputStream
     * and fires an async task, the controller's try-with-resources closes the
     * stream as soon as processAndResolveAsync() returns — before the async
     * thread finishes reading. By accepting a file path instead, the stream
     * is opened inside the async task and closed when the task finishes.
     */
    public CompletableFuture<Void> processAndResolveAsync(String filePath,
            String fileName, String format, String jobId,
            String version, String orgId) {
        return processAndResolveAsync(filePath, fileName, format, jobId, version, orgId, null);
    }

    public CompletableFuture<Void> processAndResolveAsync(String filePath,
            String fileName, String format, String jobId,
            String version, String orgId, String neo4jConfigId) {
        return processAndResolveAsync(filePath, fileName, format, jobId, version, orgId,
                neo4jConfigId, null, null, null);
    }

    public CompletableFuture<Void> processAndResolveAsync(String filePath,
            String fileName, String format, String jobId,
            String version, String orgId, String neo4jConfigId,
            String fullVersion, String sanitisedVersion, String rationalisedVersion) {
        ProgressTracker p = new ProgressTracker(jobId, logEvery);
        trackers.put(jobId, p);
        namespaceService.loadForJob(jobId, orgId);
        try (java.io.FileInputStream fis =
                    new java.io.FileInputStream(new java.io.File(filePath));
             java.io.BufferedInputStream bis =
                    new java.io.BufferedInputStream(fis, 65536)) {
            run(bis, fileName, format, jobId, version, orgId, true, neo4jConfigId,
                    fullVersion, sanitisedVersion, rationalisedVersion, p);
        } catch (Exception e) {
            log.error("Async import failed job={}: {}", jobId, e.getMessage());
        } finally {
            namespaceService.clearAfterJob(jobId);
            trackers.remove(jobId);
        }
        return CompletableFuture.completedFuture(null);
    }

    /** @deprecated Pass a file path for async imports — this overload causes
     *  WstxEOFException when the caller's stream is closed by try-with-resources
     *  before the async thread finishes reading. */
    @Deprecated
    public CompletableFuture<Void> processAndResolveAsync(InputStream in,
            String fileName, String format, String jobId,
            String version, String orgId) {
        ProgressTracker p = new ProgressTracker(jobId, logEvery);
        trackers.put(jobId, p);
        namespaceService.loadForJob(jobId, orgId);
        try {
            run(in, fileName, format, jobId, version, orgId, true, p);
        } catch (Exception e) {
            log.error("Async import failed: {}", e.getMessage());
        } finally {
            namespaceService.clearAfterJob(jobId);
        }
        return CompletableFuture.completedFuture(null);
    }

    // ── Core pipeline ─────────────────────────────────────────────────────

    /**
     * Run import directly from a server-side file path.
     * NO temp file created — reads directly from the given path.
     * Used by POST /api/import (filePath) to avoid unnecessary disk copy.
     *
     * For async large files: processAndResolveAsync(filePath) already opens
     * its own FileInputStream inside the async thread — also no temp file.
     */
    private void runFromPath(String filePath, String fileName, String format,
                              String jobId, String version, String orgId,
                              boolean exportToNeo4j,
                              ProgressTracker progress) throws Exception {
        // Delegate to streamValidateAndSave directly with the original path
        // No saveToDisk() — file is already on server disk
        setupJob(jobId, fileName, format, orgId, version, progress);

        StageTimings timings = new StageTimings();
        long pipelineStart = System.currentTimeMillis();
        try {
            // Phase 1: Parse directly from original file
            progress.setStage(ProgressTracker.Stage.STREAMING_PARSE,
                    "Parsing " + fileName + "...");
            Instant parseStartedAt = Instant.now();
            long parseStart = System.currentTimeMillis();
            Path src = java.nio.file.Paths.get(filePath);
            streamValidateAndSave(src, fileName, format, jobId, version, orgId, progress);
            timings.setParseMs(System.currentTimeMillis() - parseStart);
            updateProgress(jobId, "STREAMING_PARSE",
                    progress.getParsed(), progress.getParsed(), 50,
                    "Parsing complete: " + String.format("%,d", progress.getParsed()) + " objects");
            recordPhase(jobId, "STREAMING_PARSE", parseStartedAt, Instant.now(),
                    progress.getParsed(), "COMPLETED", null,
                    String.format("%,d objects parsed from %s in %s",
                            progress.getParsed(), fileName,
                            com.cim.model.mongo.StageTimings.format(timings.getParseMs())));
            // Phases 2 + 3 + export — same as run()
            completeImportPhases(jobId, version, orgId, exportToNeo4j,
                    progress, timings, pipelineStart);
        } catch (Exception e) {
            handleImportFailure(jobId, version, orgId, exportToNeo4j,
                    progress, timings, e);
            throw e;
        }
    }

    private void run(InputStream in, String fileName, String format,
                      String jobId, String version, String orgId,
                      boolean exportToNeo4j,
                      ProgressTracker progress) throws Exception {
        run(in, fileName, format, jobId, version, orgId, exportToNeo4j, null,
                null, null, null, progress);
    }

    private void run(InputStream in, String fileName, String format,
                      String jobId, String version, String orgId,
                      boolean exportToNeo4j,
                      String neo4jConfigId,
                      ProgressTracker progress) throws Exception {
        run(in, fileName, format, jobId, version, orgId, exportToNeo4j, neo4jConfigId,
                null, null, null, progress);
    }

    /**
     * Full internal run overload.
     *
     * @param fullVersion         Explicit Neo4j version label for FULL variant (null = use auto/default suffix).
     * @param sanitisedVersion    Explicit Neo4j version label for SANITISED variant (null = skip or use default).
     * @param rationalisedVersion Explicit Neo4j version label for RATIONALISED variant (null = skip or use default).
     */
    private void run(InputStream in, String fileName, String format,
                      String jobId, String version, String orgId,
                      boolean exportToNeo4j,
                      String neo4jConfigId,
                      String fullVersion,
                      String sanitisedVersion,
                      String rationalisedVersion,
                      ProgressTracker progress) throws Exception {

        ValidationJob job = jobRepo.findByJobId(jobId).orElseThrow();
        job.setStatus("RUNNING");
        job.setNetworkVersion(version);
        job.setOrgId(orgId);
        // Store enabled namespaces at job level for audit trail
        // Enhancement 4: Only store namespaces relevant to this org
        // (global namespaces + org-specific) — not all orgs' namespaces
        job.setEnabledNamespaces(
                namespaceService.getByOrg(orgId).stream()
                        .filter(ns -> ns.isEnabled())
                        .map(ns -> ns.getPrefix())
                        .collect(java.util.stream.Collectors.toList()));
        jobRepo.save(job);

        StageTimings timings = new StageTimings();
        long pipelineStart = System.currentTimeMillis();

        try {
            // ── Step 1: Stream parse + path-validate + save ───────────────
            progress.setStage(ProgressTracker.Stage.STREAMING_PARSE,
                    "Parsing " + format + "...");
            Instant parseStartedAt = Instant.now();
            long parseStart = System.currentTimeMillis();
            // Check if caller provided a pre-existing path (no temp copy needed)
            // runWithPath() sets this via thread-local; otherwise saveToDisk()
            Path preExistingPath = _preExistingPath.get();
            if (preExistingPath != null) {
                // filePath import — read directly, no temp file
                streamValidateAndSave(preExistingPath, fileName, format, jobId,
                                      version, orgId, progress);
            } else {
                // InputStream import — must save to temp first (stream is one-shot)
                Path tmp = saveToDisk(in, jobId, fileName);
                try {
                    streamValidateAndSave(tmp, fileName, format, jobId,
                                          version, orgId, progress);
                } finally {
                    deleteTempFile(tmp);
                }
            }
            timings.setParseMs(System.currentTimeMillis() - parseStart);
            progress.log("Parse+save done in " + timings.getParseMs() + "ms");
            // Persist phase completion to MongoDB immediately — crash
            // recovery + multi-node visibility, not just in-memory state.
            updateProgress(jobId, "STREAMING_PARSE",
                    progress.getParsed(), progress.getParsed(), 50,
                    "Parsing complete: " + String.format("%,d", progress.getParsed()) + " objects");
            recordPhase(jobId, "STREAMING_PARSE", parseStartedAt, Instant.now(),
                    progress.getParsed(), "COMPLETED", null,
                    String.format("%,d objects parsed from %s in %s",
                            progress.getParsed(), fileName,
                            com.cim.model.mongo.StageTimings.format(timings.getParseMs())));

            // ── Step 2: Resolve cross-references ──────────────────────────
            progress.setStage(ProgressTracker.Stage.RESOLVING_REFERENCES,
                    "Resolving cross-references...");
            Instant refStartedAt = Instant.now();
            long refStart = System.currentTimeMillis();
            long resolved = refResolver.resolveReferencesInMongo(
                    jobId, chunkSize, progress);
            timings.setReferenceMs(System.currentTimeMillis() - refStart);
            progress.log("References resolved: " + resolved
                    + " in " + timings.getReferenceMs() + "ms");
            recordPhase(jobId, "RESOLVING_REFERENCES", refStartedAt, Instant.now(),
                    resolved, "COMPLETED", null,
                    String.format("%,d cross-references resolved in %s",
                            resolved,
                            com.cim.model.mongo.StageTimings.format(timings.getReferenceMs())));

            // ── Phase 3: CIM Enrichment (CAISO + enabled orgs only) ───────
            // Computes nominalVoltage_1 and substationMrid_N/substationName_N
            // by walking resolved reference chains in MongoDB and writing
            // derived attributes directly onto cim_objects.
            //
            // raw_objects: intentionally untouched — kept in vendor-format shape.
            //
            // To enable for another org: add the orgId to
            // CimEnrichmentService.ENRICHMENT_ENABLED_ORGS (one line change).
            Instant enrichStartedAt = Instant.now();
            long enrichStart = System.currentTimeMillis();
            long enrichedCount = enrichmentService.enrich(jobId, orgId); // -1 = skipped
            if (enrichedCount >= 0) {
                timings.setEnrichmentMs(System.currentTimeMillis() - enrichStart);
                recordPhase(jobId, "ENRICHMENT", enrichStartedAt, Instant.now(),
                        enrichedCount, "COMPLETED", null,
                        String.format("%,d objects enriched in %s — " +
                                "nominalVoltage + substation + SGR + GR written to cim_objects",
                                enrichedCount,
                                com.cim.model.mongo.StageTimings.format(
                                        timings.getEnrichmentMs())));
                progress.log(String.format("Enrichment done: %,d objects in %s",
                        enrichedCount,
                        com.cim.model.mongo.StageTimings.format(timings.getEnrichmentMs())));
            }

            // ── Done ──────────────────────────────────────────────────────
            timings.setTotalMs(System.currentTimeMillis() - pipelineStart);
            job = jobRepo.findByJobId(jobId).orElse(job);
            job.setStatus("RESOLVED");
            job.setTotalObjects((int) progress.getParsed());
            updateProgress(jobId, "COMPLETED",
                    progress.getParsed(), progress.getParsed(), 100,
                    "Import complete");
            job.setPhysicalObjects((int) objectRepo.countByJobIdAndCategory(jobId,"PHYSICAL"));
            job.setLogicalObjects((int)  objectRepo.countByJobIdAndCategory(jobId,"LOGICAL"));
            job.setPathIssueCount((int)  countPathIssues(jobId));
            job.setStageTimings(timings);
            job.setCompletedAt(Instant.now());
            job.setProcessingMs(timings.getTotalMs());
            jobRepo.save(job);
            progress.done();

            // REQ #7: human-readable stage times in log
            log.info("Import done: job={} version={} orgId={} objects={} resolved={} "
                    + "parse={} reference={} total={}",
                    jobId, version, orgId, progress.getParsed(), resolved,
                    com.cim.model.mongo.StageTimings.format(timings.getParseMs() != null ? timings.getParseMs() : 0),
                    com.cim.model.mongo.StageTimings.format(timings.getReferenceMs() != null ? timings.getReferenceMs() : 0),
                    com.cim.model.mongo.StageTimings.format(timings.getTotalMs() != null ? timings.getTotalMs() : 0));

            // ── Auto-trigger Neo4j export (if enabled by caller) ────────────
            if (exportToNeo4j) {
                recordPhase(jobId, "NEO4J_EXPORT_TRIGGERED",
                        Instant.now(), Instant.now(), 0, "COMPLETED",
                        "Neo4j export triggered automatically after import");
                triggerAutoExport(jobId, version, orgId, neo4jConfigId,
                        fullVersion, sanitisedVersion, rationalisedVersion);
            } else {
                log.info("Neo4j export skipped (exportToNeo4j=false): job={}", jobId);
                recordPhase(jobId, "NEO4J_EXPORT",
                        Instant.now(), Instant.now(), 0, "SKIPPED",
                        "Neo4j export skipped by caller request. " +
                        "Use POST /api/admin/neo4j/export to export manually.");
            }

        } catch (Exception e) {
            timings.setTotalMs(System.currentTimeMillis() - pipelineStart);
            log.error("Import failed job={}: {}", jobId, e.getMessage());
            job = jobRepo.findByJobId(jobId).orElse(job);
            job.setStatus("FAILED"); job.setErrorMessage(e.getMessage());
            job.setStageTimings(timings); job.setCompletedAt(Instant.now());
            jobRepo.save(job);
            // Record the failure as a phase entry too — preserves which
            // stage was active when the failure occurred, with timing.
            recordPhase(jobId, progress.getStage() != null
                    ? progress.getStage().name() : "UNKNOWN",
                    Instant.now(), Instant.now(), progress.getParsed(),
                    "FAILED", e.getMessage(),
                    "Import failed: " + e.getMessage());
            progress.fail(e.getMessage());
            throw e;
        }
    }

    // ── Stream, validate, save ────────────────────────────────────────────

    private void streamValidateAndSave(Path tmp, String fileName,
                                        String format, String jobId,
                                        String version, String orgId,
                                        ProgressTracker progress) throws Exception {
        // Load cimType filter for this org.
        // raw_objects receives ALL types — complete audit record.
        // cim_objects receives only allowed types when a filter is configured.
        // Empty set = no filter = store everything (backward compatible).
        java.util.Set<String> allowedTypes = cimTypeFilter.getAllowedTypes(orgId);
        if (!allowedTypes.isEmpty())
            log.info("CimTypeFilter active: {} types allowed for orgId={}",
                    allowedTypes.size(), orgId);

        // ── Memory-safe single-pass streaming ────────────────────────────────
        //
        // DESIGN: we never accumulate two batch lists simultaneously.
        //
        //   OLD (caused OOM):
        //     rawBatch[100] + batch[100] held in heap at the same time.
        //     Each object has two LinkedHashMaps (attrs + refs).
        //     At flush point: 200 objects × maps in heap → spike.
        //
        //   NEW (this code):
        //     1. Build RawCimObject from CIMObject maps → add to rawBatch
        //     2. Immediately clear CIMObject maps (GC can reclaim original data)
        //     3. Build CimObjectRecord from the already-sanitised RawCimObject
        //        (no need to re-read the original CIMObject maps)
        //     4. Only ONE batch list lives at a time in steady-state:
        //        when rawBatch hits chunkSize we flush raw first, clear it,
        //        then flush the filtered batch.
        //
        //   PEAK HEAP:
        //     ≈ chunkSize × (1 RawCimObject + 1 CimObjectRecord)
        //     instead of chunkSize × (1 RawCimObject + 1 CimObjectRecord + 1 CIMObject-maps)
        //     Savings grow with attribute count per object (often 20–100 attrs each).
        //
        // NOTE: CimObjectRecord is built from RawCimObject to avoid holding
        //   CIMObject maps after clearMaps(). The namespace filtering logic
        //   (toRecordFromRaw) mirrors toRecord() but reads from raw.rawAttributes
        //   and raw.rawReferences instead of obj.getAttributes()/getReferences().
        //
        List<RawCimObject>    rawBatch = new ArrayList<>(chunkSize);
        List<CimObjectRecord> batch    = new ArrayList<>(chunkSize);

        progress.setTotalObjects(estimateObjectCount(tmp, format));

        java.util.function.Consumer<com.cim.model.cim.CIMObject> onObject = obj -> {
            // Step 1: capture raw record FIRST (reads obj maps)
            RawCimObject raw = toRawObject(obj, jobId, version, orgId, format, fileName);
            rawBatch.add(raw);

            // Step 2: release CIMObject maps immediately — GC can reclaim this
            // memory before we build the filtered record below.
            obj.clearMaps();

            // Step 3: build filtered CimObjectRecord from the raw record
            // (no longer touches obj.getAttributes() — maps already cleared)
            if (cimTypeFilter.isAllowed(raw.getCimType(), allowedTypes)) {
                batch.add(toRecordFromRaw(raw, jobId, version, orgId));
            }

            progress.incrementParsed();

            // Step 4: flush when raw batch is full
            if (rawBatch.size() >= chunkSize) {
                rawRepo.saveAll(new ArrayList<>(rawBatch));
                rawBatch.clear();                     // raw data leaves heap here
                if (!batch.isEmpty()) {
                    objectRepo.saveAll(new ArrayList<>(batch));
                    progress.incrementSaved(batch.size());
                    batch.clear();                    // filtered data leaves heap here
                }
            }
        };

        try (InputStream fis = Files.newInputStream(tmp)) {
            if ("MILSOFT_CSV".equalsIgnoreCase(format)) {
                milsoftParser.stream(fis, fileName, onObject);
            } else {
                rdfParser.stream(fis, fileName, onObject);
            }
        }
        // Final flush
        if (!rawBatch.isEmpty()) rawRepo.saveAll(rawBatch);
        if (!batch.isEmpty()) {
            objectRepo.saveAll(batch);
            progress.incrementSaved(batch.size());
        }
        progress.log("Stream complete: " + progress.getParsed() + " parsed → "
                + "raw_objects=" + progress.getParsed()
                + " cim_objects=" + progress.getSaved()
                + (allowedTypes.isEmpty() ? " (no filter)" : " (filtered)"));
    }

    // ── Build RawCimObject (unfiltered audit record) ──────────────────────

    private RawCimObject toRawObject(com.cim.model.cim.CIMObject obj,
                                     String jobId, String version, String orgId,
                                     String format, String fileName) {
        RawCimObject raw = new RawCimObject();
        raw.setJobId(jobId);
        raw.setRdfId(obj.getRdfId());
        raw.setMrid(obj.getMrid());
        raw.setCimType(obj.getCimType());
        raw.setName(obj.getName());
        raw.setOrgId(orgId);
        raw.setVersion(version);
        raw.setSourceFormat(format);
        raw.setSourceFile(fileName);

        // Store ALL attributes and references exactly as parsed — no filtering.
        // Key encoding: encode dots to U+FF0E for MongoDB key compatibility.
        Map<String, String> rawAttrs = new LinkedHashMap<>(obj.getAttributes().size());
        for (Map.Entry<String, String> e : obj.getAttributes().entrySet()) {
            rawAttrs.put(MapKeySanitizer.encode(e.getKey()), e.getValue());
        }
        raw.setRawAttributes(rawAttrs);

        Map<String, String> rawRefs = new LinkedHashMap<>(obj.getReferences().size());
        for (Map.Entry<String, String> e : obj.getReferences().entrySet()) {
            rawRefs.put(MapKeySanitizer.encode(e.getKey()), e.getValue());
        }
        raw.setRawReferences(rawRefs);
        return raw;
    }

    // ── Build CimObjectRecord from raw_objects Document (used by rebuild API) ──
    // Mirrors toRecord() but reads from a raw Document instead of a CIMObject.
    // Applies: namespace filtering, vendor prefix stripping, path validation,
    //          category, isRequired — same as a fresh import.
    // Does NOT apply enrichment — CimObjectsRebuildService calls enrichmentService separately.

    CimObjectRecord toRecordFromRaw(org.bson.Document raw, String jobId, String orgId) {
        try {
            CimObjectRecord r = new CimObjectRecord();
            r.setJobId(jobId);
            r.setRdfId(raw.getString("rdfId"));
            r.setMrid(raw.getString("mrid"));
            r.setCimType(raw.getString("cimType"));
            r.setName(raw.getString("name"));
            r.setOrgId(orgId);
            r.setVersion(raw.getString("version"));
            r.setSourceFormat(raw.getString("sourceFormat"));
            r.setSourceFile(raw.getString("sourceFile"));
            r.setCreatedAt(raw.get("createdAt", java.time.Instant.class));

            String category = registry.getCategory(r.getCimType());
            if ("UNKNOWN".equals(category)) category = "PHYSICAL";
            r.setCategory(category);
            r.setRequired(registry.getDefaultRequired(r.getCimType()));

            Map<String, String> filteredAttrs = new LinkedHashMap<>();
            Map<String, String> filteredRefs  = new LinkedHashMap<>();
            List<Map<String, String>> pathIssues = new ArrayList<>();

            // Process attributes from raw_objects — same namespace + prefix logic as toRecord()
            org.bson.Document rawAttrs = raw.get("attributes", org.bson.Document.class);
            if (rawAttrs != null) {
                rawAttrs.forEach((rawKey, val) -> {
                    if (val == null) return;
                    String value = val.toString();
                    if (value.isBlank()) return;
                    // raw_objects stores vendor keys as "caiso_X" (underscore-encoded)
                    // Extract prefix (part before first underscore)
                    String tag = rawKey;
                    String prefix = namespaceService.extractPrefix(tag);
                    if (namespaceService.isEnabled(jobId, prefix)) {
                        int us = tag.indexOf('_');
                        String storageKey = tag;
                        if (us > 0) {
                            String pfx = tag.substring(0, us).toLowerCase();
                            if (VENDOR_PREFIXES.contains(pfx)) storageKey = tag.substring(us + 1);
                        }
                        filteredAttrs.put(MapKeySanitizer.encode(storageKey), value);
                        if (namespaceService.shouldValidatePath(jobId, prefix)
                                && registry.isKnownClass(r.getCimType())) {
                            PathValidationResult res =
                                    registry.validateAttributePath(r.getCimType(), tag);
                            if (res.isInvalid()) {
                                pathIssues.add(Map.of(
                                    "tag", tag, "status", "INVALID_PATH",
                                    "explanation", res.getExplanation()));
                            }
                        }
                    } else {
                        pathIssues.add(Map.of(
                            "tag", tag, "status", "UNKNOWN_NAMESPACE",
                            "explanation", "Namespace '" + prefix + "' is not enabled."));
                    }
                });
            }

            // Process references from raw_objects
            org.bson.Document rawRefs = raw.get("resolvedRefIds", org.bson.Document.class);
            if (rawRefs != null) {
                rawRefs.forEach((rawKey, val) -> {
                    if (val == null) return;
                    String prefix = namespaceService.extractPrefix(rawKey);
                    if (namespaceService.isEnabled(jobId, prefix)) {
                        int us = rawKey.indexOf('_');
                        String storageKey = rawKey;
                        if (us > 0) {
                            String pfx = rawKey.substring(0, us).toLowerCase();
                            if (VENDOR_PREFIXES.contains(pfx)) storageKey = rawKey.substring(us + 1);
                        }
                        filteredRefs.put(MapKeySanitizer.encode(storageKey), val.toString());
                    }
                });
            }

            r.setAttributes(filteredAttrs);
            r.setReferences(filteredRefs);
            if (!pathIssues.isEmpty()) r.setPathIssues(pathIssues);
            r.setCreatedAt(java.time.Instant.now());
            return r;
        } catch (Exception e) {
            log.warn("toRecordFromRaw failed for rdfId={}: {}",
                    raw.getString("rdfId"), e.getMessage());
            return null;
        }
    }

    // ── Build CimObjectRecord with namespace filtering ─────────────────────

    CimObjectRecord toRecord(CIMObject obj, String jobId,
                              String version, String orgId) {
        CimObjectRecord r = new CimObjectRecord();
        r.setJobId(jobId);
        r.setRdfId(obj.getRdfId());
        r.setMrid(obj.getMrid());
        r.setCimType(obj.getCimType());
        r.setName(obj.getName());
        r.setSourceFormat(obj.getSourceFormat());
        r.setSourceFile(obj.getSourceFile());
        r.setVersion(version);
        r.setOrgId(orgId);  // REQ #1

        // Category and isRequired from OWL registry only
        String category = registry.getCategory(obj.getCimType());
        if ("UNKNOWN".equals(category)) category = "PHYSICAL"; // safe default
        r.setCategory(category);
        r.setRequired(registry.getDefaultRequired(obj.getCimType()));

        // ── REQ #2 + #3: Namespace-filtered attributes + references ──────
        Map<String,String> filteredAttrs = new LinkedHashMap<>();
        Map<String,String> filteredRefs  = new LinkedHashMap<>();
        List<Map<String,String>> pathIssues = new ArrayList<>();

        // Process attributes
        for (Map.Entry<String,String> e : obj.getAttributes().entrySet()) {
            String tag    = e.getKey();
            String value  = e.getValue();
            String prefix = namespaceService.extractPrefix(tag);

            if (namespaceService.isEnabled(jobId, prefix)) {
                // Namespace enabled → store attribute.
                // Strip vendor namespace prefix so keys are stored as plain local names
                // in cim_objects (e.g. "caiso:marketFlowLimit" → "marketFlowLimit").
                // This applies to all prefixed namespaces (caiso:, spc:, rdfs:, etc.).
                // If a CIM standard attribute and a vendor attribute share the same local
                // name, the vendor attribute (processed later) wins — intentional per req.
                String storageKey = tag.contains(":")
                        ? tag.substring(tag.lastIndexOf(':') + 1)
                        : tag;
                filteredAttrs.put(MapKeySanitizer.encode(storageKey), value);

                // Path validation — only for namespaces with validatePath=true
                if (namespaceService.shouldValidatePath(jobId, prefix)
                        && registry.isKnownClass(obj.getCimType())) {
                    PathValidationResult res =
                            registry.validateAttributePath(obj.getCimType(), tag);
                    if (res.isInvalid()) {
                        pathIssues.add(Map.of(
                            "tag",         tag,
                            "status",      "INVALID_PATH",
                            "explanation", res.getExplanation()
                        ));
                    }
                }
                // If validatePath=false (custom namespace) → store as-is, no path check
            } else {
                // REQ #3: Namespace disabled → log UNKNOWN_NAMESPACE issue
                // Do NOT store the attribute
                pathIssues.add(Map.of(
                    "tag",         tag,
                    "status",      "UNKNOWN_NAMESPACE",
                    "explanation", "Namespace '" + prefix + "' is not enabled. "
                                   + "Enable via POST /api/admin/namespaces/" + prefix
                                   + "/enable to store these attributes."
                ));
            }
        }

        // Process references (same namespace logic)
        for (Map.Entry<String,String> e : obj.getReferences().entrySet()) {
            String tag    = e.getKey();
            String prefix = namespaceService.extractPrefix(tag);
            if (namespaceService.isEnabled(jobId, prefix)) {
                // Strip vendor namespace prefix from reference keys too
                String storageKey = tag.contains(":")
                        ? tag.substring(tag.lastIndexOf(':') + 1)
                        : tag;
                filteredRefs.put(MapKeySanitizer.encode(storageKey), e.getValue());
            }
            // Disabled namespace references are silently skipped
            // (already logged under attributes or reference handling)
        }

        r.setAttributes(filteredAttrs);
        r.setReferences(filteredRefs);
        if (!pathIssues.isEmpty()) r.setPathIssues(pathIssues);

        r.setCreatedAt(Instant.now());
        return r;
    }

    // ── Build CimObjectRecord from RawCimObject (memory-safe path) ───────────
    //
    // This mirrors toRecord(CIMObject, ...) but reads from a RawCimObject whose
    // data was captured BEFORE clearMaps() was called on the originating CIMObject.
    // This lets us release CIMObject heap memory early while still doing namespace
    // filtering and path validation from the raw snapshot.
    //
    // Raw attribute keys are already MapKeySanitizer-encoded (done in toRawObject).
    // We decode them back to the original tag for namespace lookup, then re-encode
    // when storing in the filtered record — consistent with the original toRecord().
    //
    private CimObjectRecord toRecordFromRaw(RawCimObject raw,
                                             String jobId,
                                             String version,
                                             String orgId) {
        CimObjectRecord r = new CimObjectRecord();
        r.setJobId(jobId);
        r.setRdfId(raw.getRdfId());
        r.setMrid(raw.getMrid());
        r.setCimType(raw.getCimType());
        r.setName(raw.getName());
        r.setSourceFormat(raw.getSourceFormat());
        r.setSourceFile(raw.getSourceFile());
        r.setVersion(version);
        r.setOrgId(orgId);

        String category = registry.getCategory(raw.getCimType());
        if ("UNKNOWN".equals(category)) category = "PHYSICAL";
        r.setCategory(category);
        r.setRequired(registry.getDefaultRequired(raw.getCimType()));

        Map<String,String>         filteredAttrs = new LinkedHashMap<>();
        Map<String,String>         filteredRefs  = new LinkedHashMap<>();
        List<Map<String,String>>   pathIssues    = new ArrayList<>();

        // raw keys are encoded (dots → ．); decode for namespace/path logic
        for (Map.Entry<String,String> e : raw.getRawAttributes().entrySet()) {
            String encodedTag = e.getKey();
            String tag        = MapKeySanitizer.decode(encodedTag); // restore original
            String value      = e.getValue();
            String prefix     = namespaceService.extractPrefix(tag);

            if (namespaceService.isEnabled(jobId, prefix)) {
                filteredAttrs.put(encodedTag, value); // already encoded — reuse

                if (namespaceService.shouldValidatePath(jobId, prefix)
                        && registry.isKnownClass(raw.getCimType())) {
                    PathValidationResult res =
                            registry.validateAttributePath(raw.getCimType(), tag);
                    if (res.isInvalid()) {
                        pathIssues.add(Map.of(
                            "tag",         tag,
                            "status",      "INVALID_PATH",
                            "explanation", res.getExplanation()
                        ));
                    }
                }
            } else {
                pathIssues.add(Map.of(
                    "tag",         tag,
                    "status",      "UNKNOWN_NAMESPACE",
                    "explanation", "Namespace '" + prefix + "' is not enabled. "
                                   + "Enable via POST /api/admin/namespaces/" + prefix
                                   + "/enable to store these attributes."
                ));
            }
        }

        for (Map.Entry<String,String> e : raw.getRawReferences().entrySet()) {
            String encodedTag = e.getKey();
            String tag        = MapKeySanitizer.decode(encodedTag);
            String prefix     = namespaceService.extractPrefix(tag);
            if (namespaceService.isEnabled(jobId, prefix)) {
                filteredRefs.put(encodedTag, e.getValue()); // already encoded — reuse
            }
        }

        r.setAttributes(filteredAttrs);
        r.setReferences(filteredRefs);
        if (!pathIssues.isEmpty()) r.setPathIssues(pathIssues);
        r.setCreatedAt(Instant.now());
        return r;
    }

    // ── REQ #5: estimate object count for accurate percentSaved ──────────

    private long estimateObjectCount(Path tmp, String format) {
        if (!"RDF_XML".equals(format)) return -1;
        try {
            long fileSize = Files.size(tmp);
            // Rough estimate: ~500 bytes per CIM object on average in RDF/XML
            return Math.max(1, fileSize / 500);
        } catch (Exception e) { return -1; }
    }

    // ── Progress ──────────────────────────────────────────────────────────

    public Optional<ProgressTracker> getTracker(String jobId) {
        return Optional.ofNullable(trackers.get(jobId));
    }

    // ── Helpers ───────────────────────────────────────────────────────────

    private long countPathIssues(String jobId) {
        org.springframework.data.mongodb.core.query.Query q =
                new org.springframework.data.mongodb.core.query.Query(
                        org.springframework.data.mongodb.core.query.Criteria
                                .where("jobId").is(jobId)
                                .and("pathIssues.0").exists(true));
        // Use repo count — avoids injecting MongoTemplate here
        return objectRepo.findByJobId(jobId,
                org.springframework.data.domain.PageRequest.of(0, 1))
                .getTotalElements(); // approximate, good enough for reporting
    }

    private Path saveToDisk(InputStream in, String jobId,
                             String fileName) throws IOException {
        Path dir = Paths.get(tempDir);
        Files.createDirectories(dir);
        Path file = dir.resolve(jobId + "_" + fileName);
        Files.copy(in, file, StandardCopyOption.REPLACE_EXISTING);
        return file;
    }

    private void deleteTempFile(Path p) {
        try { Files.deleteIfExists(p); } catch (IOException ignored) {}
    }

    /**
     * Triggered automatically after every successful import (status=RESOLVED).
     * Finds all active Neo4jExportConfig records with autoExport=true
     * that match this orgId (or have no orgId restriction).
     * Each matching config triggers a separate async Neo4j export job.
     */
    /**
     * Triggered after every successful import (status=RESOLVED).
     *
     * FIX 1 — OrgId specific:
     *   Queries configs WHERE orgId = this import's orgId OR orgId is empty/null.
     *   A config with orgId="CAISO" only triggers for CAISO imports.
     *   A config with orgId="" triggers for ALL organisations.
     *
     * FIX 2 — Three variant support:
     *   If config has fullCimTypes + sanitisedCimTypes + rationalisedCimTypes set,
     *   triggers all three variants in one multi-variant ExportRequest.
     *   Each variant exports its own CIM type set under its own version suffix.
     *
     * FIX 3 — Version-specific query:
     *   Uses findByOrgIdAndAutoExportTrueAndActiveTrue(orgId) to get
     *   only configs matching this import's orgId.
     */
    private void triggerAutoExport(String jobId, String version, String orgId) {
        triggerAutoExport(jobId, version, orgId, null, null, null, null);
    }

    private void triggerAutoExport(String jobId, String version, String orgId,
                                    String neo4jConfigId) {
        triggerAutoExport(jobId, version, orgId, neo4jConfigId, null, null, null);
    }

    /**
     * Full overload supporting explicit per-variant Neo4j version labels.
     *
     * When any of fullVersion / sanitisedVersion / rationalisedVersion is non-null,
     * the config auto-selection is bypassed: a multi-variant ExportRequest is built
     * directly from the stored auto-export config's cimType lists, with the caller-
     * supplied version labels replacing the default {networkVersion}-0/1/2 suffixes.
     * Variants whose version label is null are skipped.
     *
     * When all three version labels are null, falls through to normal config lookup.
     *
     * @param neo4jConfigId        Optional config id (auto-select when null).
     * @param fullVersion          Neo4j version for FULL variant, or null to skip.
     * @param sanitisedVersion     Neo4j version for SANITISED variant, or null to skip.
     * @param rationalisedVersion  Neo4j version for RATIONALISED variant, or null to skip.
     */
    private void triggerAutoExport(String jobId, String version, String orgId,
                                    String neo4jConfigId,
                                    String fullVersion,
                                    String sanitisedVersion,
                                    String rationalisedVersion) {
        try {
            // ── Version-type override path ────────────────────────────────────
            // When caller supplies explicit version labels, build a multi-variant
            // request directly from the auto-export config's cimType lists.
            // Variants with a null label are skipped (rule 1).
            boolean hasVersionOverride = (fullVersion != null && !fullVersion.isBlank())
                    || (sanitisedVersion != null && !sanitisedVersion.isBlank())
                    || (rationalisedVersion != null && !rationalisedVersion.isBlank());

            if (hasVersionOverride) {
                runExportLoopWithVersions(jobId, orgId, neo4jConfigId,
                        fullVersion, sanitisedVersion, rationalisedVersion);
                return;
            }

            List<com.cim.model.mongo.Neo4jExportConfig> configs;

            // ── Explicit config requested by the caller ───────────────────────
            if (neo4jConfigId != null && !neo4jConfigId.isBlank()) {
                com.cim.model.mongo.Neo4jExportConfig pinned =
                        exportConfigRepo.findById(neo4jConfigId).orElse(null);
                if (pinned == null) {
                    log.warn("Requested neo4jConfigId='{}' not found — "
                            + "falling back to auto-selection for orgId={} job={}",
                            neo4jConfigId, orgId, jobId);
                    // Fall through to auto-selection below
                } else if (!pinned.isActive()) {
                    log.warn("Requested neo4jConfigId='{}' (name='{}') is inactive — "
                            + "falling back to auto-selection for orgId={} job={}",
                            neo4jConfigId, pinned.getConfigName(), orgId, jobId);
                    // Fall through to auto-selection below
                } else {
                    log.info("Using pinned neo4jConfigId='{}' (name='{}') for orgId={} job={}",
                            neo4jConfigId, pinned.getConfigName(), orgId, jobId);
                    configs = java.util.Collections.singletonList(pinned);
                    // Jump straight to the export loop
                    runExportLoop(jobId, orgId, configs);
                    return;
                }
            }

            // ── Auto-selection: orgId-specific + global configs ───────────────
            // FIX 1: Query orgId-specific configs directly from DB
            // Gets configs where orgId matches OR orgId is blank (applies to all)
            List<com.cim.model.mongo.Neo4jExportConfig> specificConfigs =
                    exportConfigRepo.findByOrgIdAndAutoExportTrueAndActiveTrue(orgId);
            List<com.cim.model.mongo.Neo4jExportConfig> globalConfigs =
                    exportConfigRepo.findByAutoExportTrueAndActiveTrue()
                    .stream()
                    .filter(c -> c.getOrgId() == null || c.getOrgId().isBlank())
                    .collect(java.util.stream.Collectors.toList());

            // Merge: orgId-specific + global (no orgId restriction)
            configs = new ArrayList<>();
            configs.addAll(specificConfigs);
            globalConfigs.stream()
                    .filter(g -> specificConfigs.stream()
                            .noneMatch(s -> s.getId().equals(g.getId())))
                    .forEach(configs::add);

            if (configs.isEmpty()) {
                log.info("No auto-export configs for orgId={} job={}", orgId, jobId);
                return;
            }

            // If multiple configs exist for the same orgId, use only the most recently
            // updated one. Running all of them would trigger parallel exports to the same
            // Neo4j version+orgId — the second export's clearFirst would delete nodes the
            // first export is currently writing, causing data corruption.
            if (configs.size() > 1) {
                com.cim.model.mongo.Neo4jExportConfig latest = configs.stream()
                        .max(java.util.Comparator.comparing(
                                c -> c.getUpdatedAt() != null ? c.getUpdatedAt()
                                                              : c.getCreatedAt() != null ? c.getCreatedAt()
                                                                                         : java.time.Instant.EPOCH))
                        .orElse(configs.get(0));
                log.warn("Multiple auto-export configs found for orgId={} ({}). "
                        + "Using most recently updated: '{}' (updatedAt={}). "
                        + "Skipped: {}",
                        orgId, configs.size(), latest.getConfigName(), latest.getUpdatedAt(),
                        configs.stream()
                               .filter(c -> !c.getId().equals(latest.getId()))
                               .map(com.cim.model.mongo.Neo4jExportConfig::getConfigName)
                               .collect(java.util.stream.Collectors.joining(", ")));
                configs = java.util.Collections.singletonList(latest);
            }

            runExportLoop(jobId, orgId, configs);

        } catch (Exception e) {
            // Auto-export failure must NEVER affect import status
            log.error("Auto-export trigger failed for job={}: {}", jobId, e.getMessage());
        }
    }

    /**
     * Executes the Neo4j export for a resolved list of configs (already deduplicated).
     * Extracted so both the pinned-config path and the auto-select path share the same logic.
     */
    private void runExportLoop(String jobId, String orgId,
                                List<com.cim.model.mongo.Neo4jExportConfig> configs) {
        int triggered = 0;
        for (com.cim.model.mongo.Neo4jExportConfig cfg : configs) {

            // FIX 2: Build multi-variant request if three lists are configured
            boolean hasMultiVariant =
                    (cfg.getFullCimTypes()      != null && !cfg.getFullCimTypes().isEmpty()) ||
                    (cfg.getSanitisedCimTypes() != null && !cfg.getSanitisedCimTypes().isEmpty()) ||
                    (cfg.getRationalisedCimTypes() != null && !cfg.getRationalisedCimTypes().isEmpty());

            if (hasMultiVariant) {
                // All three variants in one request
                ExportRequest req = new ExportRequest();
                req.setJobId(jobId);
                req.setOrgId(orgId);
                req.setClearFirst(cfg.isClearFirst());
                req.setFullCimTypes(cfg.getFullCimTypes()      != null
                        ? cfg.getFullCimTypes()      : new ArrayList<>());
                req.setSanitisedCimTypes(cfg.getSanitisedCimTypes() != null
                        ? cfg.getSanitisedCimTypes() : new ArrayList<>());
                req.setRationalisedCimTypes(cfg.getRationalisedCimTypes() != null
                        ? cfg.getRationalisedCimTypes() : new ArrayList<>());

                neo4jExportService.startExport(req);
                triggered++;
                log.info("Auto-export (multi-variant): config='{}' orgId={} job={} "
                        + "full={} sanitised={} rationalised={}",
                        cfg.getConfigName(), orgId, jobId,
                        req.getFullCimTypes().size(),
                        req.getSanitisedCimTypes().size(),
                        req.getRationalisedCimTypes().size());

            } else {
                // Single variant — REQ #5: default SANITISED for import flow
                List<String> types = cfg.getSanitisedCimTypes() != null
                        && !cfg.getSanitisedCimTypes().isEmpty()
                        ? cfg.getSanitisedCimTypes()
                        : (cfg.getCimTypes() != null ? cfg.getCimTypes() : new ArrayList<>());

                if (types.isEmpty()) {
                    log.warn("Config '{}' has no cimTypes — skipping",
                            cfg.getConfigName());
                    continue;
                }

                ExportRequest req = new ExportRequest(
                        jobId,
                        ExportRequest.ExportMode.CUSTOM,
                        types,
                        cfg.isClearFirst());
                req.setVersionType(ExportRequest.VersionType.SANITISED);
                req.setOrgId(orgId);

                neo4jExportService.startExport(req);
                triggered++;
                log.info("Auto-export (sanitised): config='{}' orgId={} types={} job={}",
                        cfg.getConfigName(), orgId, types.size(), jobId);
            }
        }

        if (triggered > 0)
            log.info("Auto-export complete: {} job(s) triggered for import job={} orgId={}",
                    triggered, jobId, orgId);
    }

    /**
     * Version-override export path.
     *
     * Loads the auto-export config (pinned by neo4jConfigId, or auto-selected),
     * then builds a multi-variant ExportRequest using the caller-supplied version
     * labels. Only variants with a non-null label are included (rule 1 — blank
     * version → skip that variant).
     */
    private void runExportLoopWithVersions(String jobId, String orgId,
                                            String neo4jConfigId,
                                            String fullVersion,
                                            String sanitisedVersion,
                                            String rationalisedVersion) {
        // Resolve config (same logic as the standard path)
        com.cim.model.mongo.Neo4jExportConfig cfg = null;

        if (neo4jConfigId != null && !neo4jConfigId.isBlank()) {
            com.cim.model.mongo.Neo4jExportConfig pinned =
                    exportConfigRepo.findById(neo4jConfigId).orElse(null);
            if (pinned != null && pinned.isActive()) cfg = pinned;
        }

        if (cfg == null) {
            // Auto-select: most recently updated active config for this org
            List<com.cim.model.mongo.Neo4jExportConfig> specificConfigs =
                    exportConfigRepo.findByOrgIdAndAutoExportTrueAndActiveTrue(orgId);
            List<com.cim.model.mongo.Neo4jExportConfig> globalConfigs =
                    exportConfigRepo.findByAutoExportTrueAndActiveTrue()
                    .stream()
                    .filter(c -> c.getOrgId() == null || c.getOrgId().isBlank())
                    .collect(java.util.stream.Collectors.toList());

            List<com.cim.model.mongo.Neo4jExportConfig> candidates = new ArrayList<>();
            candidates.addAll(specificConfigs);
            globalConfigs.stream()
                    .filter(g -> specificConfigs.stream()
                            .noneMatch(s -> s.getId().equals(g.getId())))
                    .forEach(candidates::add);

            if (candidates.isEmpty()) {
                log.info("Version-override export: no auto-export configs for orgId={} job={}",
                        orgId, jobId);
                return;
            }

            cfg = candidates.stream()
                    .max(java.util.Comparator.comparing(
                            c -> c.getUpdatedAt() != null ? c.getUpdatedAt()
                                    : c.getCreatedAt() != null ? c.getCreatedAt()
                                    : java.time.Instant.EPOCH))
                    .orElse(candidates.get(0));
        }

        // Build multi-variant request — include only variants with an explicit version label
        ExportRequest req = new ExportRequest();
        req.setJobId(jobId);
        req.setOrgId(orgId);
        req.setClearFirst(cfg.isClearFirst());

        if (fullVersion != null && !fullVersion.isBlank()
                && cfg.getFullCimTypes() != null && !cfg.getFullCimTypes().isEmpty()) {
            req.setFullCimTypes(cfg.getFullCimTypes());
            req.setFullNeoVersion(fullVersion);
        }
        if (sanitisedVersion != null && !sanitisedVersion.isBlank()) {
            List<String> types = cfg.getSanitisedCimTypes() != null && !cfg.getSanitisedCimTypes().isEmpty()
                    ? cfg.getSanitisedCimTypes()
                    : (cfg.getCimTypes() != null ? cfg.getCimTypes() : new ArrayList<>());
            if (!types.isEmpty()) {
                req.setSanitisedCimTypes(types);
                req.setSanitisedNeoVersion(sanitisedVersion);
            }
        }
        if (rationalisedVersion != null && !rationalisedVersion.isBlank()
                && cfg.getRationalisedCimTypes() != null && !cfg.getRationalisedCimTypes().isEmpty()) {
            req.setRationalisedCimTypes(cfg.getRationalisedCimTypes());
            req.setRationalisedNeoVersion(rationalisedVersion);
        }

        if (!req.isMultiVariant()) {
            log.warn("Version-override export: config '{}' has no matching cimType lists for "
                    + "provided version labels (full={}, sanitised={}, rationalised={}) job={}",
                    cfg.getConfigName(), fullVersion, sanitisedVersion, rationalisedVersion, jobId);
            return;
        }

        neo4jExportService.startExport(req);
        log.info("Version-override export triggered: config='{}' orgId={} job={} "
                + "full={} sanitised={} rationalised={}",
                cfg.getConfigName(), orgId, jobId, fullVersion, sanitisedVersion, rationalisedVersion);
    }

    public static String sha256(byte[] data) throws Exception {
        byte[] h = MessageDigest.getInstance("SHA-256").digest(data);
        StringBuilder sb = new StringBuilder();
        for (byte b : h) sb.append(String.format("%02x", b));
        return sb.toString();
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Async FTP/SFTP download + import
    // Called for large files (>50 MB). HTTP thread has already returned 202.
    //
    // Phase history recorded in validation_jobs.phaseHistory:
    //   FTP_DOWNLOAD (RUNNING)   → pushed immediately when download begins
    //   FTP_DOWNLOAD (COMPLETED) → file size in bytes + duration recorded
    //   FTP_DOWNLOAD (FAILED)    → pushed if download throws, with error message
    //   (STREAMING_PARSE, RESOLVING_REFERENCES, ENRICHMENT, NEO4J_EXPORT* follow
    //    via processAndResolveFromPath)
    // ─────────────────────────────────────────────────────────────────────────
    @org.springframework.scheduling.annotation.Async
    public void downloadAndImportAsync(
            com.cim.service.FtpFileService ftpFileService,
            String fileName,
            String jobId,
            String networkVersion,
            String orgId,
            boolean exportToNeo4j,
            String requestedFileType) {  // nullable — e.g. "RDF", "JSON", "MILSOFT"

        String tempFile = null;
        Instant downloadStartedAt = Instant.now();
        try {
            log.info("Async FTP/SFTP download starting: jobId={} fileName={}", jobId, fileName);

            // Push FTP_DOWNLOAD(RUNNING) so operators can see the job is actively downloading
            recordPhase(jobId, "FTP_DOWNLOAD",
                    downloadStartedAt, downloadStartedAt, 0, "RUNNING",
                    null,
                    "Downloading " + fileName + " from FTP/SFTP server...");

            long downloadStart = System.currentTimeMillis();
            tempFile = ftpFileService.downloadFile(fileName);
            long downloadMs    = System.currentTimeMillis() - downloadStart;

            long fileSizeBytes = new java.io.File(tempFile).length();
            double fileSizeMb  = fileSizeBytes / (1024.0 * 1024.0);
            Instant downloadDone = Instant.now();

            log.info("Async FTP/SFTP download complete: jobId={} file={} size={:.2f}MB time={}ms",
                    jobId, fileName, fileSizeMb, downloadMs);

            // Push FTP_DOWNLOAD(COMPLETED) with file size and duration
            recordPhase(jobId, "FTP_DOWNLOAD",
                    downloadStartedAt, downloadDone,
                    fileSizeBytes, "COMPLETED",
                    null,
                    String.format("Downloaded %s from FTP/SFTP: %.2f MB in %s",
                            fileName, fileSizeMb,
                            com.cim.model.mongo.StageTimings.format(downloadMs)));

            // Detect format from file header
            java.io.File f = new java.io.File(tempFile);
            byte[] header = new byte[512];
            int n = 0;
            try (java.io.FileInputStream fis = new java.io.FileInputStream(f)) {
                n = fis.read(header, 0, 512);
            }
            String h = new String(header, 0, Math.max(n, 0));
            String format;
            if      (h.contains("rdf:RDF") || h.contains("xmlns:cim")) format = "RDF_XML";
            else if (h.contains("@context") || h.contains("@graph"))   format = "JSON_LD";
            else if (fileName.toLowerCase().endsWith(".csv"))           format = "MILSOFT_CSV";
            else                                                         format = "RDF_XML";

            // ── Content-based fileType validation (definitive check) ─────────────
            // Now that the file is downloaded, we can verify actual content
            // against what the caller declared in the fileType parameter.
            // This is the authoritative check — the extension pre-check in the
            // controller was just a quick guard before the download started.
            if (requestedFileType != null && !requestedFileType.isBlank()) {
                String detectedClaimed = fileTypeLabel(format); // "RDF" / "JSON" / "MILSOFT"
                if (!requestedFileType.equalsIgnoreCase(detectedClaimed)) {
                    String msg = String.format(
                            "fileType mismatch: declared '%s' but file content is '%s' (%s). " +
                            "Import aborted — verify the correct file is on the FTP server.",
                            requestedFileType, detectedClaimed, format);
                    log.error("Async FTP fileType mismatch: jobId={} fileName={} declared={} detected={}",
                            jobId, fileName, requestedFileType, detectedClaimed);

                    recordPhase(jobId, "FORMAT_VALIDATION",
                            Instant.now(), Instant.now(), 0, "FAILED",
                            msg, msg);

                    jobRepo.findByJobId(jobId).ifPresent(j -> {
                        j.setStatus("FAILED");
                        j.setErrorMessage(msg);
                        j.setCompletedAt(Instant.now());
                        jobRepo.save(j);
                    });
                    return; // abort — temp file will be deleted in finally block
                }
            }

            // Patch job record with detected format
            jobRepo.findByJobId(jobId).ifPresent(j -> {
                j.setFormat(format);
                jobRepo.save(j);
            });

            // Run import: parse → MongoDB → Neo4j
            processAndResolveFromPath(
                    tempFile, fileName, format, jobId, networkVersion, orgId, exportToNeo4j);

            // ── Delete remote FTP file after successful import ────────────────
            // Only fires when cim.ftp.delete-after-import=true in application.yml.
            // A delete failure is logged as a warning — it does NOT fail the job,
            // because the import itself has already completed successfully.
            if (ftpFileService.isDeleteAfterImport()) {
                try {
                    boolean ftpDeleted = ftpFileService.deleteFile(fileName);
                    if (ftpDeleted) {
                        log.info("Remote FTP file deleted after successful import: {}", fileName);
                        recordPhase(jobId, "FTP_REMOTE_CLEANUP",
                                Instant.now(), Instant.now(), 0, "COMPLETED",
                                "Remote file deleted from FTP server after successful import.",
                                null);
                    } else {
                        log.warn("Remote FTP delete returned false for {} — file may no longer exist on the server.",
                                fileName);
                        recordPhase(jobId, "FTP_REMOTE_CLEANUP",
                                Instant.now(), Instant.now(), 0, "SKIPPED",
                                "FTP delete returned false — file may not exist on server.",
                                null);
                    }
                } catch (Exception delEx) {
                    // Non-fatal — import succeeded, just log the cleanup failure
                    log.warn("Could not delete remote FTP file {} after import (non-fatal): {}",
                            fileName, delEx.getMessage());
                    recordPhase(jobId, "FTP_REMOTE_CLEANUP",
                            Instant.now(), Instant.now(), 0, "FAILED",
                            "FTP delete failed (non-fatal): " + delEx.getMessage(),
                            "Import succeeded. Remote cleanup failed: " + delEx.getMessage());
                }
            }

        } catch (Exception e) {
            log.error("Async FTP/SFTP import failed: jobId={} fileName={} error={}",
                    jobId, fileName, e.getMessage(), e);

            recordPhase(jobId, "FTP_DOWNLOAD",
                    downloadStartedAt, Instant.now(), 0, "FAILED",
                    e.getMessage(),
                    "FTP/SFTP download failed for " + fileName + ": " + e.getMessage());

            jobRepo.findByJobId(jobId).ifPresent(j -> {
                j.setStatus("FAILED");
                j.setErrorMessage("FTP/SFTP download/import failed: " + e.getMessage());
                j.setCompletedAt(Instant.now());
                jobRepo.save(j);
            });
        } finally {
            if (tempFile != null) {
                try {
                    boolean deleted = new java.io.File(tempFile).delete();
                    log.info("Async FTP/SFTP temp file {}: {}",
                            tempFile, deleted ? "deleted" : "could not delete");
                } catch (Exception ex) {
                    log.warn("Could not delete FTP/SFTP temp file {}: {}", tempFile, ex.getMessage());
                }
            }
        }
    }

    // ──────────────────────────────────────────────────────────────────────────
    //  Format helpers
    // ──────────────────────────────────────────────────────────────────────────

    /**
     * Maps an internal format string to the public fileType label used by the API.
     *
     * Internal format  →  public fileType
     *   RDF_XML        →  RDF
     *   JSON_LD        →  JSON
     *   MILSOFT_CSV    →  MILSOFT
     *
     * This is the mirror of {@code claimedTypeFor()} in ImportController.
     */
    private static String fileTypeLabel(String internalFormat) {
        if (internalFormat == null) return "RDF";
        switch (internalFormat.toUpperCase()) {
            case "JSON_LD":     return "JSON";
            case "MILSOFT_CSV": return "MILSOFT";
            default:            return "RDF";   // RDF_XML and anything unknown
        }
    }
}
