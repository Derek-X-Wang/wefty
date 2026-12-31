package l1

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/fabric"
	"github.com/Derek-X-Wang/wefty/internal/durable"
	_ "modernc.org/sqlite"
)

const (
	DefaultLogPageLimit   = 200
	MaxLogPageLimit       = 1000
	MaxLogBatchEvents     = 256
	MaxLogEventBytes      = 4 << 20
	MaxLogUploadBodyBytes = 20 << 20
	// Ordinary log pages fit the ledger's 2 MiB response budget. A single
	// legal event can be larger after base64 encoding; allow it on its own.
	logPageTargetBytes   = 2 << 20
	logPageEnvelopeBytes = 1024
	// MaxLogPageResponseBytes accommodates a singleton with the maximum
	// raw event size, its base64 expansion and the page metadata.
	MaxLogPageResponseBytes = 6 << 20
	// MaxResultUploadBodyBytes bounds the request body of a result upload. It
	// leaves room for the base64 expansion of a document at
	// contract.MaxUploadedResultBytes plus the small envelope around it; the
	// document bound itself is enforced after decoding.
	MaxResultUploadBodyBytes = 2 << 20
)

type StoreOptions struct {
	SeatStartWait                     time.Duration
	SeatCommandMaxRuntime             time.Duration
	SeatIdleWait                      time.Duration
	SeatWarningWait                   time.Duration
	ComputerIdleWait                  time.Duration
	Clock                             Clock
	Jitter                            func(time.Duration) time.Duration
	LeaseDuration                     time.Duration
	LateEvidenceWindow                time.Duration
	NodeStaleAfter                    time.Duration
	NodeDeadAfter                     time.Duration
	ServiceStabilityWindow            time.Duration
	ServiceLogRetentionBytes          int64
	ServiceLogRetentionAge            time.Duration
	OneshotLogRetentionBytes          int64
	OneshotLogRetentionAge            time.Duration
	LogRetentionTotalBytes            int64
	PrestartInfrastructureBudget      time.Duration
	RemovalStallBound                 time.Duration
	AdminBootstrapTTL                 time.Duration
	ComputerTakeoverAuditRetentionAge time.Duration
	// ComputerBackupCap is the explicit cluster default materialized onto each
	// Computer at creation. Zero is the shipped fail-closed default.
	ComputerBackupCap int64
	// ComputerDefaultImage is the cluster's current on-demand image reference.
	// The serving node resolves it to a digest before Computer creation.
	ComputerDefaultImage    string
	ComputerSharedSeatLimit int
	// ReconfigurationHook injects deterministic state-machine crash boundaries.
	// Production callers leave it nil.
	ReconfigurationHook func(string) error
}

// Store is the durable SQLite substrate for L1 queue operations.
type Store struct {
	seatStartWait                     time.Duration
	seatCommandMaxRuntime             time.Duration
	seatIdleWait                      time.Duration
	seatWarningWait                   time.Duration
	computerIdleWait                  time.Duration
	personDeviceBinding               personDeviceBinding
	readSnapshotHardLimitForTest      time.Duration
	readSnapshotPageCutoffForTest     time.Duration
	readDB                            *sql.DB
	readSnapshotLastLog               atomic.Int64
	logSink                           atomic.Pointer[func(string, ...any)]
	readSnapshotOverruns              atomic.Uint64
	writeLockLogThreshold             time.Duration
	personObservationFallbacks        atomic.Uint64
	personObservationFallbackLastLog  atomic.Int64
	db                                *sql.DB
	settlementDB                      *sql.DB
	checkpointDB                      *sql.DB
	clock                             Clock
	restartJitter                     func(time.Duration) time.Duration
	leaseDuration                     time.Duration
	lateEvidenceWindow                time.Duration
	nodeStaleAfter                    time.Duration
	nodeDeadAfter                     time.Duration
	serviceStabilityWindow            time.Duration
	serviceLogRetentionBytes          int64
	serviceLogRetentionAge            time.Duration
	logRetention                      logRetentionLimits
	prestartInfrastructureBudget      time.Duration
	removalStallBound                 time.Duration
	adminBootstrapTTL                 time.Duration
	computerTakeoverAuditRetentionAge time.Duration
	computerBackupCap                 int64
	computerDefaultImage              string
	computerSharedSeatLimit           int
	reconfigurationHook               func(string) error
	deploymentID                      string
	seatCallSelectionMu               sync.Mutex
	seatCallSelections                map[string]*seatCallNodeSelection
	policyChangeMu                    sync.Mutex
	policyChanged                     chan struct{}
	// secretWALMu serializes SweepScrubbedSecrets. secretWALGeneration is the
	// secret_scrub_state generation the last successful WAL truncation
	// covered; secretWALTruncated is false until one has run in this process,
	// so the first sweep always truncates: a previous process may have
	// committed a scrub and exited before its sweep ran.
	secretWALMu         sync.Mutex
	secretWALGeneration int64
	secretWALTruncated  bool
	// walCheckpointMu admits one checkpoint on checkpointDB at a time; the
	// sweep waits for it and a removal only tries it. walTruncationDeferred
	// is true from a deferred checkpoint until one succeeds.
	walCheckpointMu       sync.Mutex
	walTruncationDeferred atomic.Bool
	// retentionSweep is where the reconcile pass's bounded retention steps
	// resume.
	retentionSweep retentionSweepCursor
	// serviceHealthNodes is each Node's liveness as the last committed
	// reconcile pass saw it, so the next interrupts health only on Nodes that
	// changed.
	serviceHealthNodes serviceHealthNodes
	// reconcileHoldForTest, when set before the Store is shared, observes how
	// long each committed reconcile pass held the write lock.
	reconcileHoldForTest func(time.Duration)
	// reconcileLivenessForTest, when set before the Store is shared, replaces
	// each pass's service-liveness step (interruption and the streak reset),
	// so a test can run the statements L1 had before #942 through an
	// otherwise identical pass.
	reconcileLivenessForTest func(context.Context, *sql.Tx, time.Time) (int64, error)

	// emptyClaimPollMu runs one empty-claim check at a time. The SQLite
	// library serializes memory allocation process-wide, so parallel parses
	// of the large claim query slowed every other statement, lease renewals
	// included (#1686).
	emptyClaimPollMu sync.Mutex
}

// defaultStoreClock is replaced only by TestMain in this package's tests.
// Product stores always default to the strict host boot-identity reader.
var defaultStoreClock Clock = systemClock{}

// OpenStore opens a real SQLite database, enables WAL, and applies the L1
// schema. path should name a file so queue concurrency has production SQLite
// semantics rather than an in-memory approximation.
func OpenStore(path string, options StoreOptions) (*Store, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("l1: SQLite path is required")
	}
	clock := options.Clock
	if clock == nil {
		clock = defaultStoreClock
	}
	leaseDuration := options.LeaseDuration
	if leaseDuration <= 0 {
		leaseDuration = DefaultLeaseDuration
	}
	restartJitter := options.Jitter
	if restartJitter == nil {
		restartJitter = defaultRestartJitter
	}
	lateEvidenceWindow := options.LateEvidenceWindow
	if lateEvidenceWindow <= 0 {
		lateEvidenceWindow = DefaultLateEvidenceWindow
	}
	nodeStaleAfter := options.NodeStaleAfter
	if nodeStaleAfter <= 0 {
		nodeStaleAfter = DefaultNodeStaleAfter
	}
	nodeDeadAfter := options.NodeDeadAfter
	if nodeDeadAfter <= 0 {
		nodeDeadAfter = DefaultNodeDeadAfter
	}
	if nodeDeadAfter <= nodeStaleAfter {
		return nil, fmt.Errorf("l1: node dead threshold must exceed stale threshold")
	}
	serviceStabilityWindow := options.ServiceStabilityWindow
	if serviceStabilityWindow <= 0 {
		serviceStabilityWindow = DefaultServiceStabilityWindow
	}
	serviceLogRetentionBytes := options.ServiceLogRetentionBytes
	if serviceLogRetentionBytes < 0 {
		return nil, fmt.Errorf("l1: service log retention bytes must be non-negative")
	}
	if serviceLogRetentionBytes == 0 {
		serviceLogRetentionBytes = DefaultServiceLogRetentionBytes
	}
	serviceLogRetentionAge := options.ServiceLogRetentionAge
	if serviceLogRetentionAge < 0 {
		return nil, fmt.Errorf("l1: service log retention age must be non-negative")
	}
	if serviceLogRetentionAge == 0 {
		serviceLogRetentionAge = DefaultServiceLogRetentionAge
	}
	logRetention, err := resolveLogRetentionLimits(options)
	if err != nil {
		return nil, err
	}
	prestartInfrastructureBudget := options.PrestartInfrastructureBudget
	if prestartInfrastructureBudget <= 0 {
		prestartInfrastructureBudget = DefaultPrestartInfrastructureBudget
	}
	removalStallBound := options.RemovalStallBound
	if removalStallBound <= 0 {
		removalStallBound = DefaultRemovalStallBound
	}
	adminBootstrapTTL := options.AdminBootstrapTTL
	if adminBootstrapTTL < 0 {
		return nil, fmt.Errorf("l1: admin bootstrap TTL must be non-negative")
	}
	if adminBootstrapTTL == 0 {
		adminBootstrapTTL = DefaultAdminBootstrapTTL
	}
	computerTakeoverAuditRetentionAge := options.ComputerTakeoverAuditRetentionAge
	if computerTakeoverAuditRetentionAge < 0 {
		return nil, fmt.Errorf("l1: Computer take-over audit retention age must be non-negative")
	}
	if computerTakeoverAuditRetentionAge == 0 {
		computerTakeoverAuditRetentionAge = DefaultComputerTakeoverAuditRetentionAge
	}
	if options.ComputerBackupCap < 0 {
		return nil, fmt.Errorf("l1: Computer Backup cap must be non-negative")
	}
	if err := ValidateComputerDefaultImage(options.ComputerDefaultImage); err != nil {
		return nil, fmt.Errorf("l1: default Computer image: %w", err)
	}
	sharedSeatLimit := options.ComputerSharedSeatLimit
	if sharedSeatLimit == 0 {
		sharedSeatLimit = DefaultSharedComputerSeatLimit
	}
	if sharedSeatLimit < 2 {
		return nil, fmt.Errorf("l1: shared Computer Seat limit must be at least 2")
	}
	clock, err = cacheStoreBootIdentity(clock)
	if err != nil {
		return nil, err
	}
	deploymentID, err := loadOrCreateDeploymentID(path)
	if err != nil {
		return nil, err
	}

	if options.SeatStartWait == 0 {
		options.SeatStartWait = DefaultSeatStartWait
	}
	if options.SeatStartWait < 0 {
		return nil, fmt.Errorf("l1: Seat start wait must be positive")
	}
	if options.SeatCommandMaxRuntime == 0 {
		options.SeatCommandMaxRuntime = contract.DefaultSeatCommandRuntime
	}
	if err := ValidateSeatCommandMaxRuntime(options.SeatCommandMaxRuntime); err != nil {
		return nil, err
	}
	if options.SeatIdleWait == 0 {
		options.SeatIdleWait = DefaultSeatIdleWait
	}
	if options.SeatWarningWait == 0 {
		options.SeatWarningWait = DefaultSeatWarningWait
	}
	if options.ComputerIdleWait == 0 {
		options.ComputerIdleWait = DefaultComputerIdleWait
	}
	if options.SeatIdleWait <= 0 || options.SeatWarningWait < 0 || options.SeatWarningWait >= options.SeatIdleWait || options.ComputerIdleWait <= 0 {
		return nil, fmt.Errorf("invalid Seat or Computer idle waits")
	}
	db, err := sql.Open("sqlite", sqliteDSN(path, sqliteBusyTimeout))
	if err != nil {
		return nil, fmt.Errorf("l1: open SQLite: %w", err)
	}
	db.SetMaxOpenConns(16)
	store := &Store{
		seatStartWait: options.SeatStartWait, seatCommandMaxRuntime: options.SeatCommandMaxRuntime, seatIdleWait: options.SeatIdleWait, seatWarningWait: options.SeatWarningWait, computerIdleWait: options.ComputerIdleWait,
		db: db, clock: clock, restartJitter: restartJitter, leaseDuration: leaseDuration, lateEvidenceWindow: lateEvidenceWindow,
		nodeStaleAfter: nodeStaleAfter, nodeDeadAfter: nodeDeadAfter, serviceStabilityWindow: serviceStabilityWindow,
		serviceLogRetentionBytes: serviceLogRetentionBytes, serviceLogRetentionAge: serviceLogRetentionAge,
		logRetention:                      logRetention,
		prestartInfrastructureBudget:      prestartInfrastructureBudget,
		removalStallBound:                 removalStallBound,
		adminBootstrapTTL:                 adminBootstrapTTL,
		computerTakeoverAuditRetentionAge: computerTakeoverAuditRetentionAge,
		computerBackupCap:                 options.ComputerBackupCap,
		computerDefaultImage:              options.ComputerDefaultImage,
		computerSharedSeatLimit:           sharedSeatLimit,
		reconfigurationHook:               options.ReconfigurationHook,
		deploymentID:                      deploymentID,
		policyChanged:                     make(chan struct{}),
	}
	store.setLogf(log.Printf)
	if err := store.initialize(context.Background()); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := store.initializeNodeGenerations(context.Background()); err != nil {
		_ = db.Close()
		return nil, err
	}
	// Owed-revocation settlement writes run inside a node heartbeat's budget,
	// so they get their own handle whose lock wait is short and fixed. The
	// main pool's connections keep sqliteBusyTimeout; nothing ever changes a
	// shared connection's wait. WAL is a property of the database file, which
	// initialize has already set.
	settlementDB, err := sql.Open("sqlite", sqliteDSN(path, owedRevocationWriteWait))
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("l1: open SQLite owed-revocation handle: %w", err)
	}
	settlementDB.SetMaxOpenConns(1)
	if err := settlementDB.PingContext(context.Background()); err != nil {
		_ = settlementDB.Close()
		_ = db.Close()
		return nil, fmt.Errorf("l1: open SQLite owed-revocation handle: %w", err)
	}
	store.settlementDB = settlementDB
	// The scrubbed-secret sweep's WAL truncation waits for every reader to
	// leave the WAL and holds off writers while it waits, so it gets a handle
	// of its own whose wait is short and fixed (#52). It does not share the
	// settlement handle: that handle's one connection belongs to a
	// heartbeat's budget, and a sweep holding it would make heartbeats skip
	// their settlement writes.
	checkpointDB, err := sql.Open("sqlite", sqliteDSN(path, secretWALCheckpointWait))
	if err != nil {
		_ = settlementDB.Close()
		_ = db.Close()
		return nil, fmt.Errorf("l1: open SQLite secret WAL checkpoint handle: %w", err)
	}
	checkpointDB.SetMaxOpenConns(1)
	if err := checkpointDB.PingContext(context.Background()); err != nil {
		_ = checkpointDB.Close()
		_ = settlementDB.Close()
		_ = db.Close()
		return nil, fmt.Errorf("l1: open SQLite secret WAL checkpoint handle: %w", err)
	}
	store.checkpointDB = checkpointDB
	readURL, err := url.Parse(sqliteDSN(path, sqliteBusyTimeout))
	if err != nil {
		_ = store.Close()
		return nil, err
	}
	query := readURL.Query()
	query.Set("mode", "ro")
	query.Add("_pragma", "query_only(1)")
	readURL.RawQuery = query.Encode()
	readDB, err := sql.Open("sqlite", readURL.String())
	if err != nil {
		_ = store.Close()
		return nil, fmt.Errorf("l1: open SQLite read pool: %w", err)
	}
	readDB.SetMaxOpenConns(readSnapshotLimit)
	readDB.SetMaxIdleConns(readSnapshotLimit)
	if err := readDB.PingContext(context.Background()); err != nil {
		_ = readDB.Close()
		_ = store.Close()
		return nil, fmt.Errorf("l1: open SQLite read pool: %w", err)
	}
	store.readDB = readDB
	return store, nil
}

// sqliteDSN is the one way L1 opens its database file: foreign keys and
// secure delete on, immediate write transactions, busyTimeout as the
// connection's wait on SQLite's write lock, and the platform's durability
// pragmas, so an acknowledged commit survives power loss (#599).
func sqliteDSN(path string, busyTimeout time.Duration) string {
	query := make(url.Values)
	query.Add("_pragma", fmt.Sprintf("busy_timeout(%d)", busyTimeout.Milliseconds()))
	query.Add("_pragma", "foreign_keys(1)")
	query.Add("_pragma", "secure_delete(1)")
	for _, pragma := range durable.SQLitePragmas() {
		query.Add("_pragma", pragma)
	}
	query.Set("_txlock", "immediate")
	return (&url.URL{Scheme: "file", Path: path, RawQuery: query.Encode()}).String()
}

// loadOrCreateDeploymentID reads this database's authority instance identity,
// creating it on first boot.
//
// Creation publishes a fully synced file with a link that never replaces, so of
// two racing first boots exactly one identity wins and the other reads it, and
// power loss leaves either no file or the whole identity (#599). An empty file
// is what an older L1 left when it died between creating the name and syncing
// its bytes; it never held an identity anything could have used, so it is
// discarded and the identity created as on first boot. A file that holds bytes
// and is not an identity stays a hard failure: that is damage, not a first boot
// that never finished.
// syncIdentityDirectory is durable.SyncDir, behind a seam so a test can prove
// an identity read from disk is made durable before it is used.
var syncIdentityDirectory = durable.SyncDir

func loadOrCreateDeploymentID(databasePath string) (string, error) {
	path := databasePath + ".authority-instance"
	dir, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return "", fmt.Errorf("l1: open authority instance identity directory: %w", err)
	}
	defer dir.Close()
	name := filepath.Base(path)
	// Each pass either returns or observes a change another boot made to the
	// name (its create won, or it discarded the empty file first), so a few
	// passes always settle.
	for range 8 {
		payload, err := dir.ReadFile(name)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			value := make([]byte, 32)
			if _, err := rand.Read(value); err != nil {
				return "", fmt.Errorf("l1: generate authority instance identity: %w", err)
			}
			generated := hex.EncodeToString(value)
			err := durable.CreateFile(dir, name, []byte(generated), 0o600)
			if err == nil {
				return generated, nil
			}
			if !errors.Is(err, fs.ErrExist) {
				return "", fmt.Errorf("l1: create authority instance identity: %w", err)
			}
		case err != nil:
			return "", fmt.Errorf("l1: read authority instance identity: %w", err)
		case len(payload) == 0:
			if err := discardEmptyIdentity(dir, name); err != nil {
				return "", fmt.Errorf("l1: discard empty authority instance identity: %w", err)
			}
		default:
			identity := strings.TrimSpace(string(payload))
			decoded, err := hex.DecodeString(identity)
			if err != nil || len(decoded) != 32 {
				return "", fmt.Errorf("l1: authority instance identity is invalid")
			}
			// The boot that published this identity may have died before
			// syncing the directory, so its name may not be durable yet.
			// Nothing builds on an identity that power loss could still take.
			if err := syncIdentityDirectory(dir); err != nil {
				return "", fmt.Errorf("l1: sync authority instance identity directory: %w", err)
			}
			return identity, nil
		}
	}
	return "", fmt.Errorf("l1: authority instance identity did not settle")
}

// discardEmptyIdentity removes the empty identity file at name, and only that
// file. Every boot discarding it locks the file first, then re-checks under the
// lock that the name still holds that same file and that it is still empty, so
// no boot can remove an identity another boot has since published in its place.
// Publishing never replaces a name, so only a discard can change what the name
// holds while the lock is held.
func discardEmptyIdentity(dir *os.Root, name string) error {
	file, err := dir.Open(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer file.Close()
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX); err != nil {
		return err
	}
	defer syscall.Flock(int(file.Fd()), syscall.LOCK_UN)
	locked, err := file.Stat()
	if err != nil {
		return err
	}
	current, err := dir.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !os.SameFile(locked, current) || locked.Size() != 0 {
		return nil
	}
	if err := dir.Remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return durable.SyncDir(dir)
}

func (s *Store) initialize(ctx context.Context) error {
	var mode string
	if err := s.db.QueryRowContext(ctx, "PRAGMA journal_mode=WAL").Scan(&mode); err != nil {
		return fmt.Errorf("l1: enable SQLite WAL: %w", err)
	}
	if !strings.EqualFold(mode, "wal") {
		return fmt.Errorf("l1: SQLite did not enable WAL (mode %q)", mode)
	}
	// Data-format changes must alter DDL or a migration marker (for example
	// user_version) so upgrade fingerprints refuse unsafe binary rollback.
	const schema = `
CREATE TABLE IF NOT EXISTS lease_sleep_clock (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1),
 boot_id TEXT NOT NULL,
 offset_lo_ns INTEGER NOT NULL,
 offset_hi_ns INTEGER NOT NULL CHECK(offset_lo_ns<=offset_hi_ns)
);
CREATE TABLE IF NOT EXISTS jobs (
  job_id TEXT PRIMARY KEY,
  dispatch_key TEXT NOT NULL UNIQUE,
  request_hash TEXT NOT NULL,
  spec_json BLOB NOT NULL,
  state TEXT NOT NULL,
  current_attempt_id TEXT,
  completion_replay_attempt_id TEXT,
  fence_counter INTEGER NOT NULL DEFAULT 0,
  prestart_retry_count INTEGER NOT NULL DEFAULT 0 CHECK(prestart_retry_count >= 0),
  prestart_budget_deadline_ns INTEGER,
  prestart_next_retry_at_ns INTEGER,
  prestart_terminal_reason TEXT,
  image_resolution_json BLOB,
  image_resolution_hash TEXT,
  parent_job_id TEXT,
  parent_attempt_id TEXT,
  originating_submitter TEXT NOT NULL DEFAULT '',
  instance_namespace TEXT NOT NULL DEFAULT '',
  instance_key TEXT,
  instance_class TEXT NOT NULL DEFAULT '' CHECK(instance_class IN ('', 'one-shot', 'service')),
  submitted_by_run_ledger INTEGER NOT NULL DEFAULT 0 CHECK(submitted_by_run_ledger IN (0, 1)),
  spawn_depth INTEGER NOT NULL DEFAULT 0 CHECK(spawn_depth >= 0),
  created_ns INTEGER NOT NULL,
  updated_ns INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS jobs_claim_order ON jobs(state, created_ns, job_id);
CREATE INDEX IF NOT EXISTS jobs_parent_order ON jobs(parent_job_id, created_ns, job_id);
CREATE TABLE IF NOT EXISTS job_tags (
  job_id TEXT NOT NULL REFERENCES jobs(job_id) ON DELETE CASCADE,
  tag TEXT NOT NULL,
  PRIMARY KEY (job_id, tag)
);
CREATE TABLE IF NOT EXISTS job_required_capabilities (
  job_id TEXT NOT NULL REFERENCES jobs(job_id) ON DELETE CASCADE,
  capability TEXT NOT NULL,
  PRIMARY KEY (job_id, capability)
);
CREATE TABLE IF NOT EXISTS nodes (
  node_id TEXT PRIMARY KEY,
  identity_node_id TEXT NOT NULL,
  boot_session_id TEXT NOT NULL,
  connect_host TEXT NOT NULL DEFAULT '',
  root_instance_id TEXT NOT NULL DEFAULT '',
  os TEXT NOT NULL,
  architecture TEXT NOT NULL,
  agent_version TEXT NOT NULL,
  capabilities_json BLOB NOT NULL,
  capability_revision INTEGER NOT NULL DEFAULT 1 CHECK(capability_revision >= 1),
  capability_observed_ns INTEGER NOT NULL DEFAULT 0,
  missing_capabilities_json BLOB NOT NULL DEFAULT '[]',
  capability_reason_code TEXT NOT NULL DEFAULT '',
  state TEXT NOT NULL,
  last_heartbeat_ns INTEGER NOT NULL,
  max_oneshot_slots INTEGER NOT NULL CHECK(max_oneshot_slots >= 0),
  max_service_slots INTEGER NOT NULL CHECK(max_service_slots >= 0),
  authority_generation INTEGER NOT NULL DEFAULT 0 CHECK(authority_generation >= 0),
  claims_enabled INTEGER NOT NULL DEFAULT 0 CHECK(claims_enabled IN (0, 1)),
  automatically_admitted INTEGER NOT NULL DEFAULT 0 CHECK(automatically_admitted IN (0, 1)),
  intent_revision INTEGER NOT NULL DEFAULT 0 CHECK(intent_revision >= 0),
  intent_reason TEXT NOT NULL DEFAULT '',
  intent_updated_at INTEGER,
  intent_actor TEXT NOT NULL DEFAULT '',
  last_condition_json BLOB
);
CREATE TABLE IF NOT EXISTS node_tags (
  node_id TEXT NOT NULL REFERENCES nodes(node_id) ON DELETE CASCADE,
  tag TEXT NOT NULL,
  PRIMARY KEY (node_id, tag)
);
CREATE TABLE IF NOT EXISTS attempts (
  attempt_id TEXT PRIMARY KEY,
  job_id TEXT NOT NULL,
  node_id TEXT NOT NULL REFERENCES nodes(node_id),
  boot_session_id TEXT NOT NULL,
  state TEXT NOT NULL,
  fencing_token TEXT NOT NULL,
  lease_expires_ns INTEGER NOT NULL,
  authority_generation INTEGER NOT NULL DEFAULT 0 CHECK(authority_generation >= 0),
  completion_key TEXT,
  completion_hash TEXT,
  result_json BLOB,
  termination_initiator TEXT CHECK(termination_initiator IN ('', 'agent', 'guardian')),
  image_observation_json BLOB,
  image_observation_hash TEXT,
  started_ns INTEGER,
  late_result_json BLOB,
  late_result_observed_ns INTEGER,
  late_result_authority_lost_ns INTEGER,
  late_result_is_late INTEGER NOT NULL DEFAULT 0 CHECK(late_result_is_late IN (0, 1)),
  created_ns INTEGER NOT NULL,
  updated_ns INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS attempts_job ON attempts(job_id);
-- One service's attempts newest- or oldest-first: the summary floor and the
-- sweep's bounded walk below it read only the entries they need (#939).
CREATE INDEX IF NOT EXISTS attempts_job_created ON attempts(job_id, created_ns, attempt_id);
-- Attempts by state and lease deadline: a reconcile pass reads only the active
-- Attempts whose lease has run out, not every active Job (#948).
CREATE INDEX IF NOT EXISTS attempts_lease_expiry ON attempts(state, lease_expires_ns);
-- A Node's Attempts by state: a claim's prior-boot embargo and one-shot slot
-- count read only the claiming Node's active Attempts, not the whole history
-- (#948).
CREATE INDEX IF NOT EXISTS attempts_node_state ON attempts(node_id, state, boot_session_id);
-- attempt_credentials stores only the SHA-256 digest of each minted bearer.
-- It carries no expiry: liveness is read from the attempt on every request,
-- so a row can never outlive the authority it names.
CREATE TABLE IF NOT EXISTS attempt_credentials (
  token_hash TEXT PRIMARY KEY,
  attempt_id TEXT NOT NULL,
  job_id TEXT NOT NULL,
  node_id TEXT NOT NULL,
  originating_submitter TEXT NOT NULL DEFAULT '',
  submitted_by_run_ledger INTEGER NOT NULL DEFAULT 0 CHECK(submitted_by_run_ledger IN (0, 1)),
  spawn_depth INTEGER NOT NULL DEFAULT 0 CHECK(spawn_depth >= 0),
  created_ns INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS attempt_credentials_attempt ON attempt_credentials(attempt_id);
CREATE TABLE IF NOT EXISTS service_jobs (
  job_id TEXT PRIMARY KEY REFERENCES jobs(job_id) ON DELETE CASCADE,
  desired_state TEXT NOT NULL CHECK(desired_state IN ('running', 'stopped')),
  bound_node_id TEXT REFERENCES nodes(node_id),
  restart_streak INTEGER NOT NULL DEFAULT 0 CHECK(restart_streak >= 0),
  lifetime_restart_count INTEGER NOT NULL DEFAULT 0 CHECK(lifetime_restart_count >= 0),
  lease_loss_count INTEGER NOT NULL DEFAULT 0 CHECK(lease_loss_count >= 0),
  next_restart_at INTEGER,
  published_port INTEGER CHECK(published_port BETWEEN 1 AND 65535),
  last_failure BLOB,
  healthy_since_ns INTEGER,
  published_attempt_id TEXT REFERENCES attempts(attempt_id) ON DELETE SET NULL,
  display_endpoint TEXT,
  policy_stop_json BLOB
);
CREATE INDEX IF NOT EXISTS service_jobs_bound_desired ON service_jobs(bound_node_id, desired_state);
-- Deleting an attempt (summary pruning, removal) looks up the service that
-- publishes it for the ON DELETE SET NULL above; without this index each
-- deleted attempt scans every service (#939).
CREATE INDEX IF NOT EXISTS service_jobs_published_attempt ON service_jobs(published_attempt_id)
  WHERE published_attempt_id IS NOT NULL;
-- Healthy services by bound Node, and services whose failure streak a stable
-- run may reset by when their health began: each reconcile pass reads only
-- the healthy services of Nodes not alive or re-registered, and only the
-- services due a reset, never every service (#942).
CREATE INDEX IF NOT EXISTS service_jobs_healthy_node ON service_jobs(bound_node_id)
  WHERE healthy_since_ns IS NOT NULL;
CREATE INDEX IF NOT EXISTS service_jobs_stability_due ON service_jobs(healthy_since_ns)
  WHERE restart_streak>0 AND healthy_since_ns IS NOT NULL;
CREATE TABLE IF NOT EXISTS computers (
  computer_id TEXT PRIMARY KEY,
  name TEXT NOT NULL UNIQUE,
  placement_node_id TEXT NOT NULL,
  bound_node_id TEXT,
  grants_json BLOB NOT NULL,
  storage_id TEXT NOT NULL UNIQUE,
  storage_generation INTEGER NOT NULL CHECK(storage_generation > 0),
	desired_disk_bytes INTEGER NOT NULL CHECK(desired_disk_bytes > 0),
	backup_cap INTEGER NOT NULL DEFAULT 0 CHECK(backup_cap >= 0),
  seat_limit INTEGER NOT NULL DEFAULT 0 CHECK(seat_limit >= 0),
  idle_action TEXT NOT NULL DEFAULT 'nothing' CHECK(idle_action IN ('delete', 'stop', 'nothing')),
  network TEXT NOT NULL DEFAULT 'internet' CHECK(network IN ('internet', 'none')),
  seat_request_made INTEGER NOT NULL DEFAULT 0 CHECK(seat_request_made IN (0, 1)),
  desired_state TEXT NOT NULL CHECK(desired_state IN ('running', 'stopped', 'removed')),
  intent_revision INTEGER NOT NULL CHECK(intent_revision > 0),
  applied_revision INTEGER NOT NULL CHECK(applied_revision >= 0 AND applied_revision <= intent_revision),
  current_job_id TEXT NOT NULL UNIQUE REFERENCES jobs(job_id),
  current_spec_revision INTEGER NOT NULL CHECK(current_spec_revision > 0),
  reconfiguration_phase TEXT NOT NULL CHECK(reconfiguration_phase IN ('stable', 'projecting', 'resetting', 'backing_up', 'restoring', 'cloning', 'exporting', 'importing', 'reimaging', 'growing', 'removing')),
  reconfiguration_revision INTEGER CHECK(reconfiguration_revision > 0),
  submit_enabled INTEGER NOT NULL DEFAULT 0 CHECK(submit_enabled IN (0, 1)),
  submit_intent_revision INTEGER NOT NULL DEFAULT 0 CHECK(submit_intent_revision >= 0),
  submit_max_inflight INTEGER NOT NULL DEFAULT 20 CHECK(submit_max_inflight > 0),
  submit_policy_revision INTEGER NOT NULL DEFAULT 0 CHECK(submit_policy_revision >= 0),
  removal_outcome TEXT NOT NULL DEFAULT '' CHECK(removal_outcome IN ('', 'removal_pending', 'removed_reduced', 'removed_verified')),
  created_ns INTEGER NOT NULL,
  updated_ns INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS computers_binding ON computers(bound_node_id, desired_state);
CREATE INDEX IF NOT EXISTS computers_created_id ON computers(created_ns, computer_id);
CREATE TABLE IF NOT EXISTS computer_submission_audit (
  audit_id TEXT PRIMARY KEY,
  computer_id TEXT NOT NULL REFERENCES computers(computer_id) ON DELETE CASCADE,
  submit_intent_revision INTEGER NOT NULL CHECK(submit_intent_revision >= 0),
  policy_revision INTEGER NOT NULL CHECK(policy_revision > 0),
  actor_fabric_id TEXT NOT NULL,
  actor_user_id TEXT NOT NULL,
  actor_device_id TEXT NOT NULL,
  previous_enabled INTEGER NOT NULL CHECK(previous_enabled IN (0, 1)),
  submit_enabled INTEGER NOT NULL CHECK(submit_enabled IN (0, 1)),
  submit_max_inflight INTEGER NOT NULL CHECK(submit_max_inflight > 0),
  idempotency_key TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  mutation_applied INTEGER NOT NULL CHECK(mutation_applied IN (0, 1)),
  created_ns INTEGER NOT NULL,
  UNIQUE(computer_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS computer_submission_audit_revision
ON computer_submission_audit(computer_id, submit_intent_revision, created_ns);
CREATE TRIGGER IF NOT EXISTS computer_submission_audit_no_update
BEFORE UPDATE ON computer_submission_audit BEGIN SELECT RAISE(ABORT, 'computer submission audit is immutable'); END;
CREATE TRIGGER IF NOT EXISTS computer_submission_audit_no_delete
BEFORE DELETE ON computer_submission_audit BEGIN SELECT RAISE(ABORT, 'computer submission audit is immutable'); END;
CREATE TABLE IF NOT EXISTS computer_job_projections (
  computer_id TEXT NOT NULL REFERENCES computers(computer_id) ON DELETE CASCADE,
  job_id TEXT NOT NULL UNIQUE REFERENCES jobs(job_id),
  spec_revision INTEGER NOT NULL CHECK(spec_revision > 0),
  current INTEGER NOT NULL CHECK(current IN (0, 1)),
	chown INTEGER NOT NULL DEFAULT 0 CHECK(chown IN (0, 1)),
  created_ns INTEGER NOT NULL,
  retired_ns INTEGER,
  PRIMARY KEY(computer_id, spec_revision)
);
CREATE UNIQUE INDEX IF NOT EXISTS computer_current_projection
  ON computer_job_projections(computer_id) WHERE current=1;
CREATE TABLE IF NOT EXISTS computer_intent_history (
  computer_id TEXT NOT NULL REFERENCES computers(computer_id) ON DELETE CASCADE,
  intent_revision INTEGER NOT NULL CHECK(intent_revision > 0),
	operation TEXT NOT NULL CHECK(operation IN ('create', 'start', 'stop', 'restart', 'remove', 'project', 'reset', 'backup_create', 'backup_cap', 'restore', 'clone', 'custody_export', 'custody_import', 'reimage', 'grow', 'abort')),
  desired_state TEXT NOT NULL CHECK(desired_state IN ('running', 'stopped', 'removed')),
  storage_id TEXT NOT NULL,
	storage_generation INTEGER NOT NULL CHECK(storage_generation > 0),
	backup_cap INTEGER NOT NULL DEFAULT 0 CHECK(backup_cap >= 0),
  job_id TEXT NOT NULL REFERENCES jobs(job_id),
  spec_revision INTEGER NOT NULL CHECK(spec_revision > 0),
  actor TEXT NOT NULL,
  created_ns INTEGER NOT NULL,
  PRIMARY KEY(computer_id, intent_revision)
);
CREATE TABLE IF NOT EXISTS computer_storage_generations (
  computer_id TEXT NOT NULL REFERENCES computers(computer_id) ON DELETE CASCADE,
  storage_id TEXT NOT NULL,
  storage_generation INTEGER NOT NULL CHECK(storage_generation > 0),
  disk_bytes INTEGER NOT NULL CHECK(disk_bytes > 0),
  phase TEXT NOT NULL CHECK(phase IN ('current', 'staging', 'retired')),
  reset_revision INTEGER CHECK(reset_revision > 0),
  created_ns INTEGER NOT NULL,
  retired_ns INTEGER,
  PRIMARY KEY(computer_id, storage_generation),
  UNIQUE(storage_id, storage_generation)
);
CREATE UNIQUE INDEX IF NOT EXISTS computer_storage_current
  ON computer_storage_generations(computer_id) WHERE phase='current';
CREATE UNIQUE INDEX IF NOT EXISTS computer_storage_staging
  ON computer_storage_generations(computer_id) WHERE phase='staging';
CREATE TABLE IF NOT EXISTS computer_storage_resets (
  computer_id TEXT NOT NULL REFERENCES computers(computer_id) ON DELETE CASCADE,
  intent_revision INTEGER NOT NULL CHECK(intent_revision > 0),
  storage_id TEXT NOT NULL,
  old_generation INTEGER NOT NULL CHECK(old_generation > 0),
  new_generation INTEGER NOT NULL CHECK(new_generation > old_generation),
	  disk_bytes INTEGER NOT NULL CHECK(disk_bytes > 0),
	  bound_node_id TEXT NOT NULL,
	  root_instance_id TEXT NOT NULL,
	  job_id TEXT NOT NULL REFERENCES jobs(job_id),
  cleanup_fence TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  request_hash TEXT NOT NULL,
	  status TEXT NOT NULL CHECK(status IN ('reserved', 'prepared', 'published', 'retired', 'failed', 'cleanup_owed', 'superseded')),
  failure_code TEXT NOT NULL DEFAULT '',
  verification_receipt_json BLOB,
  verification_receipt_hash TEXT,
  acknowledgement_key TEXT,
  acknowledgement_hash TEXT,
	resume_desired_running INTEGER NOT NULL DEFAULT 0 CHECK(resume_desired_running IN (0, 1)),
  requested_ns INTEGER NOT NULL,
  verified_ns INTEGER,
  published_ns INTEGER,
  completed_ns INTEGER,
  PRIMARY KEY(computer_id, intent_revision),
  UNIQUE(computer_id, idempotency_key)
);
CREATE UNIQUE INDEX IF NOT EXISTS computer_storage_reset_active
	  ON computer_storage_resets(computer_id) WHERE status IN ('reserved', 'prepared', 'published');
CREATE TABLE IF NOT EXISTS computer_storage_grows (
  computer_id TEXT NOT NULL REFERENCES computers(computer_id) ON DELETE CASCADE,
  operation_revision INTEGER NOT NULL CHECK(operation_revision > 0),
  storage_id TEXT NOT NULL,
  storage_generation INTEGER NOT NULL CHECK(storage_generation > 0),
  old_disk_bytes INTEGER NOT NULL CHECK(old_disk_bytes > 0),
  new_disk_bytes INTEGER NOT NULL CHECK(new_disk_bytes > old_disk_bytes),
  bound_node_id TEXT NOT NULL,
  root_instance_id TEXT NOT NULL,
  job_id TEXT NOT NULL REFERENCES jobs(job_id),
  operation_fence TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('planned', 'applied', 'failed', 'superseded')),
  failure_code TEXT NOT NULL DEFAULT '',
  receipt_json BLOB,
  receipt_hash TEXT,
  acknowledgement_key TEXT,
  acknowledgement_hash TEXT,
  requested_ns INTEGER NOT NULL,
  completed_ns INTEGER,
  PRIMARY KEY(computer_id, operation_revision),
  UNIQUE(computer_id, idempotency_key)
);
CREATE UNIQUE INDEX IF NOT EXISTS computer_storage_grow_active
  ON computer_storage_grows(computer_id) WHERE status='planned';
CREATE TABLE IF NOT EXISTS computer_reimage_operations (
  computer_id TEXT NOT NULL REFERENCES computers(computer_id) ON DELETE CASCADE,
  operation_revision INTEGER NOT NULL CHECK(operation_revision > 0),
  old_job_id TEXT NOT NULL REFERENCES jobs(job_id),
  staging_job_id TEXT NOT NULL REFERENCES jobs(job_id),
  storage_id TEXT NOT NULL,
  storage_generation INTEGER NOT NULL CHECK(storage_generation > 0),
  bound_node_id TEXT NOT NULL,
  root_instance_id TEXT NOT NULL,
  operation_fence TEXT NOT NULL,
  target_reference TEXT NOT NULL,
  target_digest TEXT NOT NULL,
  chown INTEGER NOT NULL CHECK(chown IN (0, 1)),
  idempotency_key TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('planned', 'preflight_verified', 'completed', 'failed', 'superseded')),
  preflight_receipt_json BLOB,
  preflight_receipt_hash TEXT,
  acknowledgement_key TEXT,
  acknowledgement_hash TEXT,
  preflight_refusals INTEGER NOT NULL DEFAULT 0 CHECK(preflight_refusals >= 0),
  requested_ns INTEGER NOT NULL,
  verified_ns INTEGER,
  completed_ns INTEGER,
  PRIMARY KEY(computer_id, operation_revision),
  UNIQUE(computer_id, idempotency_key)
);
CREATE UNIQUE INDEX IF NOT EXISTS computer_reimage_active
  ON computer_reimage_operations(computer_id) WHERE status IN ('planned', 'preflight_verified');
CREATE TABLE IF NOT EXISTS computer_reconfiguration_aborts (
  computer_id TEXT NOT NULL REFERENCES computers(computer_id) ON DELETE CASCADE,
  aborted_revision INTEGER NOT NULL CHECK(aborted_revision > 0),
  intent_revision INTEGER NOT NULL CHECK(intent_revision > aborted_revision),
  aborted_phase TEXT NOT NULL CHECK(aborted_phase IN ('backing_up', 'resetting', 'restoring', 'cloning', 'exporting', 'importing', 'reimaging', 'growing')),
  idempotency_key TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  actor TEXT NOT NULL,
  created_ns INTEGER NOT NULL,
  PRIMARY KEY(computer_id, intent_revision),
  UNIQUE(computer_id, idempotency_key)
);
CREATE TABLE IF NOT EXISTS computer_backup_operations (
  computer_id TEXT NOT NULL REFERENCES computers(computer_id) ON DELETE CASCADE,
  operation_revision INTEGER NOT NULL CHECK(operation_revision > 0),
  backup_id TEXT NOT NULL UNIQUE,
  copy_id TEXT NOT NULL UNIQUE,
  source_storage_id TEXT NOT NULL,
  source_generation INTEGER NOT NULL CHECK(source_generation > 0),
  allocated_size INTEGER NOT NULL CHECK(allocated_size > 0),
  bound_node_id TEXT NOT NULL,
  root_instance_id TEXT NOT NULL,
  job_id TEXT NOT NULL REFERENCES jobs(job_id),
  cleanup_fence TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('planned', 'published', 'failed', 'superseded')),
  failure_code TEXT NOT NULL DEFAULT '',
  resume_desired_running INTEGER NOT NULL CHECK(resume_desired_running IN (0, 1)),
  receipt_json BLOB,
  receipt_hash TEXT,
  acknowledgement_key TEXT,
  acknowledgement_hash TEXT,
  requested_ns INTEGER NOT NULL,
  completed_ns INTEGER,
  PRIMARY KEY(computer_id, operation_revision),
  UNIQUE(computer_id, idempotency_key)
);
CREATE UNIQUE INDEX IF NOT EXISTS computer_backup_operation_active
  ON computer_backup_operations(computer_id) WHERE status='planned';
CREATE TABLE IF NOT EXISTS computer_storage_copy_operations (
  destination_computer_id TEXT NOT NULL,
  operation TEXT NOT NULL CHECK(operation IN ('restore', 'clone', 'import')),
  operation_revision INTEGER NOT NULL CHECK(operation_revision > 0),
  source_computer_id TEXT NOT NULL,
  backup_id TEXT NOT NULL,
  copy_id TEXT NOT NULL,
  source_storage_id TEXT NOT NULL,
  source_generation INTEGER NOT NULL CHECK(source_generation > 0),
  source_size INTEGER NOT NULL CHECK(source_size > 0),
  source_digest TEXT NOT NULL,
  destination_storage_id TEXT NOT NULL,
  old_generation INTEGER NOT NULL CHECK(old_generation >= 0),
  destination_generation INTEGER NOT NULL CHECK(destination_generation > 0),
  destination_size INTEGER NOT NULL CHECK(destination_size > 0),
  bound_node_id TEXT NOT NULL,
  root_instance_id TEXT NOT NULL,
  job_id TEXT NOT NULL REFERENCES jobs(job_id),
  cleanup_fence TEXT NOT NULL,
	export_id TEXT NOT NULL DEFAULT '',
	external_path TEXT NOT NULL DEFAULT '',
	manifest_digest TEXT NOT NULL DEFAULT '',
	source_spec_json BLOB NOT NULL DEFAULT X'',
	source_spec_hash TEXT NOT NULL DEFAULT '',
	actor TEXT NOT NULL DEFAULT '',
  keep_old_as_backup INTEGER NOT NULL CHECK(keep_old_as_backup IN (0, 1)),
  old_backup_id TEXT UNIQUE,
  old_copy_id TEXT UNIQUE,
  idempotency_key TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('reserved', 'prepared', 'published', 'retired', 'complete', 'failed', 'cleanup_owed', 'superseded')),
	  failure_code TEXT NOT NULL DEFAULT '',
	preparation_outcome_json BLOB,
	preparation_acknowledgement_key TEXT,
	preparation_acknowledgement_hash TEXT,
  verification_receipt_json BLOB,
  verification_receipt_hash TEXT,
  old_backup_receipt_json BLOB,
  old_backup_absence_receipt_json BLOB,
  old_backup_absence_acknowledgement_key TEXT,
  old_backup_absence_acknowledgement_hash TEXT,
  acknowledgement_key TEXT,
  acknowledgement_hash TEXT,
  authority_revoked_ns INTEGER,
	authority_revocation_receipt_json BLOB,
	  retirement_acknowledgement_key TEXT,
	  retirement_acknowledgement_hash TEXT,
  requested_ns INTEGER NOT NULL,
  verified_ns INTEGER,
  published_ns INTEGER,
  completed_ns INTEGER,
  PRIMARY KEY(destination_computer_id, operation_revision),
  UNIQUE(destination_computer_id, idempotency_key),
  UNIQUE(backup_id, idempotency_key)
);
CREATE UNIQUE INDEX IF NOT EXISTS computer_storage_copy_active
  ON computer_storage_copy_operations(destination_computer_id)
  WHERE status IN ('reserved', 'prepared', 'published');
CREATE TABLE IF NOT EXISTS computer_storage_operation_failures (
  computer_id TEXT NOT NULL,
  operation_revision INTEGER NOT NULL CHECK(operation_revision > 0),
  stage TEXT NOT NULL CHECK(stage IN ('prepare', 'retire')),
  verb TEXT NOT NULL CHECK(verb IN ('import', 'clone', 'restore', 'reset', 'backup', 'grow')),
  failed_attempts INTEGER NOT NULL CHECK(failed_attempts >= 0),
  first_failed_ns INTEGER,
  last_failed_ns INTEGER NOT NULL,
  last_failure_class TEXT NOT NULL,
  last_failure_code TEXT NOT NULL,
  last_failure_detail TEXT NOT NULL DEFAULT '',
  last_helper_generation INTEGER NOT NULL DEFAULT 0,
  exhausted_ns INTEGER,
  PRIMARY KEY(computer_id, operation_revision, stage)
);
CREATE TABLE IF NOT EXISTS computer_storage_operation_failure_reports (
  computer_id TEXT NOT NULL,
  report_id TEXT NOT NULL,
  operation_revision INTEGER NOT NULL CHECK(operation_revision > 0),
  stage TEXT NOT NULL CHECK(stage IN ('prepare', 'retire')),
  report_hash TEXT NOT NULL,
  reported_ns INTEGER NOT NULL,
  PRIMARY KEY(computer_id, report_id)
);
CREATE TABLE IF NOT EXISTS backups (
  backup_id TEXT PRIMARY KEY,
  computer_id TEXT NOT NULL REFERENCES computers(computer_id) ON DELETE CASCADE,
  source_storage_id TEXT NOT NULL,
  source_generation INTEGER NOT NULL CHECK(source_generation > 0),
  created_ns INTEGER NOT NULL,
  allocated_size INTEGER NOT NULL CHECK(allocated_size > 0),
  content_digest TEXT NOT NULL CHECK(substr(content_digest,1,7)='sha256:' AND length(content_digest)=71 AND substr(content_digest,8) NOT GLOB '*[^0-9a-f]*'),
  encryption TEXT NOT NULL CHECK(encryption='none'),
  provenance_id TEXT NOT NULL UNIQUE,
  status TEXT NOT NULL CHECK(status IN ('available', 'pruning', 'pruned')),
  pruned_ns INTEGER
);
CREATE TABLE IF NOT EXISTS backup_copies (
  copy_id TEXT PRIMARY KEY,
  backup_id TEXT NOT NULL,
  node_id TEXT NOT NULL,
  root_instance_id TEXT NOT NULL,
  allocated_size INTEGER NOT NULL CHECK(allocated_size > 0),
  content_digest TEXT NOT NULL,
  phase TEXT NOT NULL CHECK(phase IN ('published', 'removal_pending', 'removed')),
  cleanup_fence TEXT,
  created_ns INTEGER NOT NULL,
  removed_ns INTEGER
);
CREATE UNIQUE INDEX IF NOT EXISTS backup_one_v1_copy ON backup_copies(backup_id) WHERE phase<>'removed';
CREATE TABLE IF NOT EXISTS storage_provenance (
  provenance_id TEXT PRIMARY KEY,
  kind TEXT NOT NULL CHECK(kind IN ('backup', 'restore', 'clone', 'export', 'import')),
  source_storage_id TEXT NOT NULL,
  source_generation INTEGER NOT NULL CHECK(source_generation > 0),
  backup_id TEXT NOT NULL REFERENCES backups(backup_id),
  destination_computer_id TEXT REFERENCES computers(computer_id),
  destination_storage_id TEXT,
  destination_generation INTEGER CHECK(destination_generation > 0),
  created_ns INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS computer_backup_prunes (
  computer_id TEXT NOT NULL REFERENCES computers(computer_id) ON DELETE CASCADE,
  intent_revision INTEGER NOT NULL CHECK(intent_revision > 0),
  backup_id TEXT NOT NULL REFERENCES backups(backup_id),
  copy_id TEXT NOT NULL REFERENCES backup_copies(copy_id),
  cleanup_fence TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  actor TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('planned', 'removed', 'superseded')),
  receipt_json BLOB,
  acknowledgement_key TEXT,
  acknowledgement_hash TEXT,
  requested_ns INTEGER NOT NULL,
  completed_ns INTEGER,
  PRIMARY KEY(computer_id, backup_id),
  UNIQUE(computer_id, idempotency_key)
);
CREATE TABLE IF NOT EXISTS computer_custody_exports (
  export_id TEXT PRIMARY KEY,
  computer_id TEXT NOT NULL REFERENCES computers(computer_id),
  operation_revision INTEGER NOT NULL CHECK(operation_revision > 0),
  backup_id TEXT NOT NULL REFERENCES backups(backup_id),
  copy_id TEXT NOT NULL REFERENCES backup_copies(copy_id),
  source_storage_id TEXT NOT NULL,
  source_generation INTEGER NOT NULL CHECK(source_generation > 0),
  allocated_size INTEGER NOT NULL CHECK(allocated_size > 0),
  content_digest TEXT NOT NULL,
  bound_node_id TEXT NOT NULL,
  root_instance_id TEXT NOT NULL,
  external_path TEXT NOT NULL,
  custody_fence TEXT NOT NULL,
  source_spec_json BLOB NOT NULL,
  source_spec_hash TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('planned', 'available', 'failed', 'superseded')),
	failure_code TEXT NOT NULL DEFAULT '',
  manifest_digest TEXT NOT NULL DEFAULT '',
  receipt_json BLOB,
  acknowledgement_key TEXT,
  acknowledgement_hash TEXT,
  operator_attestation_key TEXT,
  operator_attestation_actor TEXT NOT NULL DEFAULT '',
  requested_ns INTEGER NOT NULL,
  completed_ns INTEGER,
  operator_attested_ns INTEGER,
  UNIQUE(computer_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS custody_exports_storage ON computer_custody_exports(source_storage_id, source_generation);
CREATE TABLE IF NOT EXISTS admin_policy (
  singleton INTEGER PRIMARY KEY CHECK(singleton=1),
  revision INTEGER NOT NULL CHECK(revision >= 0),
  bootstrap_open INTEGER NOT NULL DEFAULT 1 CHECK(bootstrap_open IN (0, 1)),
  authority_generation INTEGER NOT NULL DEFAULT 1 CHECK(authority_generation > 0),
  updated_ns INTEGER NOT NULL CHECK(updated_ns >= 0)
);
INSERT OR IGNORE INTO admin_policy(singleton, revision, bootstrap_open, authority_generation, updated_ns)
VALUES(1, 0, 1, 1, 0);
CREATE TABLE IF NOT EXISTS admins (
  fabric_id TEXT NOT NULL,
  user_id TEXT NOT NULL,
  device_id TEXT NOT NULL DEFAULT '',
  added_revision INTEGER NOT NULL CHECK(added_revision > 0),
  added_ns INTEGER NOT NULL,
  PRIMARY KEY(fabric_id, user_id)
);
CREATE TABLE IF NOT EXISTS authenticated_people (
  fabric_id TEXT NOT NULL,
  user_id TEXT NOT NULL,
  last_device_id TEXT NOT NULL,
  last_seen_ns INTEGER NOT NULL,
  PRIMARY KEY(fabric_id, user_id)
);
CREATE TRIGGER IF NOT EXISTS admins_bounded_before_insert
BEFORE INSERT ON admins WHEN (SELECT COUNT(*) FROM admins) >= 32
BEGIN SELECT RAISE(ABORT, 'admin policy limit reached'); END;
CREATE TABLE IF NOT EXISTS admin_policy_audit (
  subject_device_id TEXT NOT NULL DEFAULT '',
  revision INTEGER PRIMARY KEY CHECK(revision > 0),
  operation TEXT NOT NULL CHECK(operation IN ('bootstrap', 'add', 'remove', 'reset', 'rebind')),
  actor_kind TEXT NOT NULL CHECK(actor_kind IN ('fabric_person', 'local_operator')),
  actor_fabric_id TEXT NOT NULL,
  actor_user_id TEXT NOT NULL,
  actor_device_id TEXT NOT NULL,
  subject_fabric_id TEXT NOT NULL,
  subject_user_id TEXT NOT NULL,
  created_ns INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS admin_bootstrap_challenges (
  singleton INTEGER PRIMARY KEY CHECK(singleton=1),
  nonce_hash TEXT NOT NULL UNIQUE,
  deployment_hash TEXT NOT NULL,
  authority_generation INTEGER NOT NULL CHECK(authority_generation > 0),
  created_ns INTEGER NOT NULL,
  expires_ns INTEGER NOT NULL CHECK(expires_ns > created_ns)
);
CREATE TABLE IF NOT EXISTS computer_grants (
  computer_id TEXT NOT NULL REFERENCES computers(computer_id) ON DELETE CASCADE,
  fabric_id TEXT NOT NULL,
  user_id TEXT NOT NULL,
  permission TEXT NOT NULL CHECK(permission IN ('none', 'view', 'control')),
  policy_revision INTEGER NOT NULL CHECK(policy_revision > 0),
  updated_ns INTEGER NOT NULL,
  PRIMARY KEY(computer_id, fabric_id, user_id)
);
CREATE TABLE IF NOT EXISTS computer_policy_audit (
  policy_revision INTEGER NOT NULL CHECK(policy_revision > 0),
  computer_id TEXT NOT NULL,
  operation TEXT NOT NULL CHECK(operation IN ('grant', 'grant_delete', 'admin_remove', 'admin_reset')),
  actor_kind TEXT NOT NULL CHECK(actor_kind IN ('fabric_person', 'local_operator')),
  actor_fabric_id TEXT NOT NULL,
  actor_user_id TEXT NOT NULL,
  actor_device_id TEXT NOT NULL,
  subject_fabric_id TEXT NOT NULL,
  subject_user_id TEXT NOT NULL,
  previous_permission TEXT NOT NULL CHECK(previous_permission IN ('none', 'view', 'control')),
  permission TEXT NOT NULL CHECK(permission IN ('none', 'view', 'control')),
  idempotency_key TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  created_ns INTEGER NOT NULL,
  PRIMARY KEY(policy_revision, computer_id, subject_fabric_id, subject_user_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS computer_policy_audit_replay
  ON computer_policy_audit(computer_id, idempotency_key) WHERE idempotency_key<>'';
CREATE TABLE IF NOT EXISTS computer_policy_revocations (
  policy_revision INTEGER NOT NULL CHECK(policy_revision > 0),
  computer_id TEXT NOT NULL,
  subject_fabric_id TEXT NOT NULL,
  subject_user_id TEXT NOT NULL,
  target_permission TEXT NOT NULL CHECK(target_permission IN ('none', 'view')),
  created_ns INTEGER NOT NULL,
  PRIMARY KEY(policy_revision, computer_id, subject_fabric_id, subject_user_id)
);
CREATE TABLE IF NOT EXISTS computer_policy_issued (
  node_id TEXT NOT NULL,
  boot_session_id TEXT NOT NULL,
  policy_generation INTEGER NOT NULL CHECK(policy_generation > 0),
  policy_revision INTEGER NOT NULL CHECK(policy_revision >= 0),
  snapshot_digest TEXT NOT NULL,
  expires_ns INTEGER NOT NULL,
  issued_ns INTEGER NOT NULL,
  PRIMARY KEY(node_id, boot_session_id, policy_generation, policy_revision, snapshot_digest)
);
CREATE TABLE IF NOT EXISTS computer_policy_installations (
  node_id TEXT NOT NULL,
  boot_session_id TEXT NOT NULL,
  policy_generation INTEGER NOT NULL CHECK(policy_generation > 0),
  policy_revision INTEGER NOT NULL CHECK(policy_revision >= 0),
  snapshot_digest TEXT NOT NULL,
  installed_ns INTEGER NOT NULL,
  PRIMARY KEY(node_id, boot_session_id, policy_generation)
);
CREATE TABLE IF NOT EXISTS computer_takeover_audit (
  attempt_id TEXT NOT NULL,
  event_id TEXT NOT NULL,
  event_kind TEXT NOT NULL CHECK(event_kind IN ('admission_denied', 'session_open', 'session_close', 'control_acquired', 'control_released', 'admin_overrode')),
  computer_id TEXT NOT NULL,
  job_id TEXT NOT NULL,
  session_id TEXT NOT NULL,
  fabric_id TEXT NOT NULL,
  user_id TEXT NOT NULL,
  device_id TEXT NOT NULL,
  authorized_role TEXT NOT NULL CHECK(authorized_role IN ('', 'view', 'control')),
  admitted_mode TEXT NOT NULL CHECK(admitted_mode IN ('', 'view', 'controller')),
  policy_revision INTEGER NOT NULL CHECK(policy_revision >= 0),
  authority_generation INTEGER NOT NULL CHECK(authority_generation >= 0),
  occurred_ns INTEGER NOT NULL,
  stored_ns INTEGER NOT NULL,
  reason TEXT NOT NULL,
  event_count INTEGER NOT NULL CHECK(event_count >= 0),
  request_hash TEXT NOT NULL,
  PRIMARY KEY(attempt_id, event_id)
);
CREATE INDEX IF NOT EXISTS computer_takeover_audit_computer_time
  ON computer_takeover_audit(computer_id, occurred_ns, attempt_id, event_id);
-- computer_owed_revocations keeps the explicit L3 revocation an
-- authority-losing Computer mutation owes, written in that mutation's own
-- transaction, until the run ledger takes it (#554). recorded_attempt_ids_json
-- names the attempts whose passes it ends: those that could hold one when the
-- mutation began. A late settlement revokes exactly those, one attempt-scoped
-- request each, and gathers their receipts in attempt_receipts_json. A settled
-- row is the audit record: immutable, never deleted.
CREATE TABLE IF NOT EXISTS computer_owed_revocations (
  revocation_id INTEGER PRIMARY KEY AUTOINCREMENT,
  computer_id TEXT NOT NULL,
  host_node_id TEXT NOT NULL,
  verb TEXT NOT NULL CHECK(verb IN ('stop', 'restart', 'reset', 'project', 'reimage', 'remove', 'grow_acknowledgement', 'attempt_completion')),
  reason TEXT NOT NULL CHECK(reason <> ''),
  scope TEXT NOT NULL CHECK(scope IN ('revoke_all', 'attempt')),
  computer_attempt_id TEXT NOT NULL DEFAULT '',
  recorded_attempt_ids_json BLOB NOT NULL,
  attempt_receipts_json BLOB NOT NULL DEFAULT X'5B5D',
  created_ns INTEGER NOT NULL,
  settle_failures INTEGER NOT NULL DEFAULT 0 CHECK(settle_failures >= 0),
  last_failure TEXT NOT NULL DEFAULT '',
  last_failure_ns INTEGER,
  settlement TEXT NOT NULL DEFAULT '' CHECK(settlement IN ('', 'revoked', 'nothing_to_revoke', 'no_run_ledger', 'host_dead')),
  settled_ns INTEGER,
  receipt_json BLOB,
  CHECK((scope = 'attempt') = (computer_attempt_id <> '')),
  CHECK((settlement = '') = (settled_ns IS NULL)),
  CHECK((settlement = 'revoked') = (receipt_json IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS computer_owed_revocations_computer
  ON computer_owed_revocations(computer_id, revocation_id) WHERE settled_ns IS NULL;
CREATE INDEX IF NOT EXISTS computer_owed_revocations_host
  ON computer_owed_revocations(host_node_id, revocation_id) WHERE settled_ns IS NULL;
CREATE TRIGGER IF NOT EXISTS computer_owed_revocations_settled_immutable
BEFORE UPDATE ON computer_owed_revocations WHEN OLD.settled_ns IS NOT NULL
BEGIN SELECT RAISE(ABORT, 'a settled Computer revocation is immutable'); END;
CREATE TRIGGER IF NOT EXISTS computer_owed_revocations_no_delete
BEFORE DELETE ON computer_owed_revocations BEGIN SELECT RAISE(ABORT, 'Computer revocation audit is immutable'); END;
CREATE TABLE IF NOT EXISTS service_restart_requests (
  job_id TEXT NOT NULL REFERENCES service_jobs(job_id) ON DELETE CASCADE,
  idempotency_key TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  created_ns INTEGER NOT NULL,
  PRIMARY KEY(job_id, idempotency_key)
);
CREATE TABLE IF NOT EXISTS log_events (
  ordinal INTEGER PRIMARY KEY AUTOINCREMENT,
  job_id TEXT NOT NULL REFERENCES jobs(job_id) ON DELETE CASCADE,
  attempt_id TEXT NOT NULL REFERENCES attempts(attempt_id) ON DELETE CASCADE,
  stream TEXT NOT NULL,
  sequence INTEGER NOT NULL,
  sequence_end INTEGER NOT NULL,
  timestamp_ns INTEGER NOT NULL,
  bytes BLOB NOT NULL,
  event_json BLOB NOT NULL,
  UNIQUE(attempt_id, stream, sequence)
);
CREATE INDEX IF NOT EXISTS log_events_job_order ON log_events(job_id, ordinal);
-- Oldest-first eviction across jobs (the one-shot age bound and the
-- cluster-wide ceiling) walks this index instead of every job.
CREATE INDEX IF NOT EXISTS log_events_age_order ON log_events(timestamp_ns, ordinal);
-- The highest sequence accepted per attempt stream. Upload continuity and
-- replay idempotency read it, never the retained log_events rows, so log
-- retention may delete any row.
CREATE TABLE IF NOT EXISTS log_stream_continuity (
  attempt_id TEXT NOT NULL REFERENCES attempts(attempt_id) ON DELETE CASCADE,
  stream TEXT NOT NULL,
  accepted_through INTEGER NOT NULL CHECK(accepted_through >= 0),
  PRIMARY KEY(attempt_id, stream)
) WITHOUT ROWID;
-- One row per one-time data migration, written in the same transaction as
-- the migration's rows, so a crash before the commit leaves the migration to
-- run again on the next open instead of being skipped for good.
CREATE TABLE IF NOT EXISTS l1_data_migrations (
  name TEXT PRIMARY KEY,
  applied_ns INTEGER NOT NULL
);
-- The resume point of a data migration that runs in bounded batches after
-- open, committed with each batch; its l1_data_migrations marker replaces it
-- with the last batch. ceiling_ordinal fixes, on the first batch, the last
-- row the migration may have to touch.
CREATE TABLE IF NOT EXISTS l1_data_migration_cursors (
  name TEXT PRIMARY KEY,
  through_ordinal INTEGER NOT NULL,
  ceiling_ordinal INTEGER NOT NULL
);
-- job_results holds one result document per job: the run's own verdict,
-- uploaded by the node that produced it. It is one row, not a log: a retry
-- replaces it, because the result of a job is whatever its latest attempt
-- concluded. It cascades with the job for the same reason logs do -- the
-- document is evidence about that job and outlives nothing else.
CREATE TABLE IF NOT EXISTS job_results (
  job_id TEXT PRIMARY KEY REFERENCES jobs(job_id) ON DELETE CASCADE,
  attempt_id TEXT NOT NULL,
  document BLOB NOT NULL,
  sha256 TEXT NOT NULL,
  skip_reason TEXT NOT NULL DEFAULT '',
  uploaded_ns INTEGER NOT NULL
);
-- job_log_truncations is the one aggregate retention marker per job, one-shot
-- or service. It replaced #49's service-only service_log_truncations, whose
-- rows migrateServiceLogTruncations carries over on an existing database.
CREATE TABLE IF NOT EXISTS job_log_truncations (
  job_id TEXT PRIMARY KEY REFERENCES jobs(job_id) ON DELETE CASCADE,
  bound_kind TEXT NOT NULL CHECK(bound_kind IN ('bytes', 'age', 'total')),
  evicted_event_count INTEGER NOT NULL CHECK(evicted_event_count >= 0),
  evicted_byte_count INTEGER NOT NULL CHECK(evicted_byte_count >= 0),
  evicted_through_ordinal INTEGER NOT NULL CHECK(evicted_through_ordinal >= 0),
  earliest_retained_ns INTEGER,
  updated_ns INTEGER NOT NULL
);
-- Retained raw log payload, maintained by triggers so neither the per-job cap
-- at append nor the cluster-wide ceiling in the sweep has to SUM log_events.
-- The counters are a cache of SUM(LENGTH(bytes)); ensureLogUsageCounters
-- rebuilds them from log_events when the singleton total row is absent.
CREATE TABLE IF NOT EXISTS job_log_usage (
  job_id TEXT PRIMARY KEY REFERENCES jobs(job_id) ON DELETE CASCADE,
  retained_bytes INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS job_log_usage_retained ON job_log_usage(retained_bytes);
CREATE TABLE IF NOT EXISTS log_usage_total (
  singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
  retained_bytes INTEGER NOT NULL
);
CREATE TRIGGER IF NOT EXISTS log_events_usage_insert AFTER INSERT ON log_events BEGIN
  INSERT INTO job_log_usage(job_id, retained_bytes) VALUES(NEW.job_id, LENGTH(NEW.bytes))
    ON CONFLICT(job_id) DO UPDATE SET retained_bytes=job_log_usage.retained_bytes+excluded.retained_bytes;
  UPDATE log_usage_total SET retained_bytes=retained_bytes+LENGTH(NEW.bytes) WHERE singleton=1;
END;
CREATE TRIGGER IF NOT EXISTS log_events_usage_delete AFTER DELETE ON log_events BEGIN
  UPDATE job_log_usage SET retained_bytes=MAX(retained_bytes-LENGTH(OLD.bytes), 0) WHERE job_id=OLD.job_id;
  UPDATE log_usage_total SET retained_bytes=MAX(retained_bytes-LENGTH(OLD.bytes), 0) WHERE singleton=1;
END;
CREATE TRIGGER IF NOT EXISTS log_events_usage_update AFTER UPDATE OF bytes, job_id ON log_events BEGIN
  UPDATE job_log_usage SET retained_bytes=MAX(retained_bytes-LENGTH(OLD.bytes), 0) WHERE job_id=OLD.job_id;
  INSERT INTO job_log_usage(job_id, retained_bytes) VALUES(NEW.job_id, LENGTH(NEW.bytes))
    ON CONFLICT(job_id) DO UPDATE SET retained_bytes=job_log_usage.retained_bytes+excluded.retained_bytes;
  UPDATE log_usage_total SET retained_bytes=MAX(retained_bytes-LENGTH(OLD.bytes)+LENGTH(NEW.bytes), 0) WHERE singleton=1;
END;
CREATE TABLE IF NOT EXISTS service_removals (
  job_id TEXT PRIMARY KEY REFERENCES jobs(job_id) ON DELETE CASCADE,
  bound_node_id TEXT NOT NULL,
  removal_generation INTEGER NOT NULL CHECK(removal_generation > 0),
  cleanup_fence TEXT NOT NULL,
  root_instance_id TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('removal_pending', 'agent_cleaned', 'removed_verified', 'forgotten_cleanup_unverified', 'stalled_cleanup_unverified')),
  cleanup_status TEXT NOT NULL DEFAULT 'pending' CHECK(cleanup_status IN ('pending', 'quarantined', 'acknowledged')),
  requested_ns INTEGER NOT NULL,
  cleanup_acknowledgement_key TEXT,
  cleanup_acknowledgement_hash TEXT,
  cleanup_quarantine_json BLOB,
  stall_evidence_json BLOB,
  stall_acknowledgement_key TEXT,
  stall_acknowledgement_hash TEXT,
  stalled_ns INTEGER,
  agent_cleaned_ns INTEGER,
  removed_ns INTEGER
);
CREATE TABLE IF NOT EXISTS service_tombstones (
  job_id TEXT PRIMARY KEY,
  dispatch_key_hash TEXT NOT NULL UNIQUE,
  request_hash TEXT NOT NULL,
  created_ns INTEGER NOT NULL,
  removal_requested_ns INTEGER NOT NULL,
  removed_ns INTEGER NOT NULL,
  outcome TEXT NOT NULL CHECK(outcome IN ('verified_removed', 'force_forgotten', 'cleanup_stalled')),
  last_bound_node_id TEXT NOT NULL,
  removal_generation INTEGER NOT NULL CHECK(removal_generation > 0),
  root_instance_id TEXT NOT NULL,
  cleanup_acknowledged_ns INTEGER,
  cleanup_acknowledgement_key TEXT,
  cleanup_acknowledgement_hash TEXT,
  stall_evidence_json BLOB,
  stall_acknowledgement_key TEXT,
  stall_acknowledgement_hash TEXT,
  stalled_ns INTEGER
);
-- job_log_jsonl held one empty row per job: JSONL has been derived from
-- log_events at read time since #49, and nothing read the table (#52).
DROP TABLE IF EXISTS job_log_jsonl;
`
	if _, err := s.db.ExecContext(ctx, schema+seatApprovalSchema+computerSeatSchema+seatRoomSchema+seatCallSchema+seatLogSchema+seatRunSchema); err != nil {
		return fmt.Errorf("l1: apply SQLite schema: %w", err)
	}
	if err := s.migrateSeatRuns(ctx); err != nil {
		return err
	}
	if err := s.migrateSeatLife(ctx); err != nil {
		return err
	}
	if err := s.migrateSeatLifecycle(ctx); err != nil {
		return err
	}
	if err := s.migrateSeatLogs(ctx); err != nil {
		return err
	}
	if err := s.migrateSeatCalls(ctx); err != nil {
		return err
	}

	if err := s.migrateAdminPersonDevice(ctx); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, "nodes", "last_condition_json", "BLOB"); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, "nodes", "automatically_admitted", "INTEGER NOT NULL DEFAULT 0 CHECK(automatically_admitted IN (0, 1))"); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, "nodes", "heartbeat_sleep_ns", "INTEGER NOT NULL DEFAULT 0"); err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, `CREATE TRIGGER IF NOT EXISTS nodes_heartbeat_sleep_reset
 AFTER UPDATE OF last_heartbeat_ns ON nodes BEGIN
  UPDATE nodes SET heartbeat_sleep_ns=0 WHERE node_id=NEW.node_id;
 END;`); err != nil {
		return err
	}
	if err := s.initializeNodeListing(ctx); err != nil {
		return err
	}
	if err := s.initializeJobListing(ctx); err != nil {
		return err
	}
	if err := s.seedLogContinuity(ctx); err != nil {
		return err
	}
	if err := s.migrateServiceLogTruncations(ctx); err != nil {
		return err
	}
	if err := s.ensureLogUsageCounters(ctx); err != nil {
		return err
	}
	if err := s.markLogEventDocumentsCompactOnNewDatabase(ctx); err != nil {
		return err
	}
	if err := s.initializeInstanceKeys(ctx); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, "service_jobs", "display_endpoint", "TEXT"); err != nil {
		return err
	}
	// A database from before restart: on-failure gains the nullable policy
	// stop column; every existing service reads it as absent.
	if err := s.ensureColumn(ctx, "service_jobs", "policy_stop_json", "BLOB"); err != nil {
		return err
	}
	for _, column := range []string{"originating_submitter", "parent_job_id"} {
		if err := s.ensureColumn(ctx, "service_tombstones", column, "TEXT NOT NULL DEFAULT ''"); err != nil {
			return err
		}
	}
	if err := s.initializeOneshotRestart(ctx); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, "jobs", "completion_replay_attempt_id", "TEXT"); err != nil {
		return err
	}
	for _, column := range []struct{ name, definition string }{
		{"cancel_settle_by_ns", "INTEGER"},
		{"outcome", "TEXT NOT NULL DEFAULT '' CHECK(outcome IN ('', 'canceled'))"},
		{"parent_job_id", "TEXT"},
		{"parent_attempt_id", "TEXT"},
		{"originating_submitter", "TEXT NOT NULL DEFAULT ''"},
		// A job stored before L1 classified its submitter reads as not the run
		// ledger. That is the fail-closed direction for new work: a current L3
		// also sends the withhold label, so only an unlabelled legacy job is
		// affected, and it keeps the credentials it was created expecting.
		{"submitted_by_run_ledger", "INTEGER NOT NULL DEFAULT 0 CHECK(submitted_by_run_ledger IN (0, 1))"},
		{"spawn_depth", "INTEGER NOT NULL DEFAULT 0 CHECK(spawn_depth >= 0)"},
	} {
		if err := s.ensureColumn(ctx, "jobs", column.name, column.definition); err != nil {
			return err
		}
	}
	// jobs_cancel_settlement holds canceled Jobs by state and settlement
	// deadline, so a reconcile pass reads only the active ones past their
	// deadline, not every active Job (#948). Both indexes follow the columns
	// they need.
	if _, err := s.db.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS jobs_parent_order
		ON jobs(parent_job_id, created_ns, job_id);
		CREATE INDEX IF NOT EXISTS jobs_cancel_settlement
		ON jobs(state, cancel_settle_by_ns) WHERE outcome='canceled'`); err != nil {
		return fmt.Errorf("l1: ensure child job order and cancellation settlement indexes: %w", err)
	}
	if err := s.ensureColumn(ctx, "service_jobs", "lease_loss_count", "INTEGER NOT NULL DEFAULT 0 CHECK(lease_loss_count >= 0)"); err != nil {
		return err
	}
	// Keep historical rows unknown. Only an accepted renewal sets this time;
	// generic Attempt updates and primary heartbeats cannot stand in for it.
	if err := s.ensureColumn(ctx, "attempts", "last_renewal_ns", "INTEGER"); err != nil {
		return err
	}
	// A completion records who asked its exit-code payload to end, '' for no
	// one. An attempt completed before L1 kept that fact reads NULL: unknown,
	// not a payload's own exit.
	if err := s.ensureColumn(ctx, "attempts", "termination_initiator", "TEXT CHECK(termination_initiator IN ('', 'agent', 'guardian'))"); err != nil {
		return err
	}
	// Append after all older Attempt migrations so fresh and upgraded tables
	// have the same column order and rollback schema fingerprint.
	if err := s.migrateAttemptLeaseClock(ctx); err != nil {
		return err
	}
	if err := initializeLeaseSleepClock(ctx, s.db, s.clock); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, "computer_takeover_audit", "stored_ns", "INTEGER NOT NULL DEFAULT 0"); err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE computer_takeover_audit SET stored_ns=occurred_ns WHERE stored_ns=0`); err != nil {
		return fmt.Errorf("l1: backfill Computer take-over storage time: %w", err)
	}
	if _, err := s.db.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS computer_takeover_audit_computer_stored
		ON computer_takeover_audit(computer_id, stored_ns)`); err != nil {
		return fmt.Errorf("l1: ensure Computer take-over stored-order index: %w", err)
	}
	if err := s.ensureColumn(ctx, "computers", "backup_cap", "INTEGER NOT NULL DEFAULT 0 CHECK(backup_cap >= 0)"); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, "computers", "desired_disk_bytes", "INTEGER NOT NULL DEFAULT 1 CHECK(desired_disk_bytes > 0)"); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, "computer_intent_history", "backup_cap", "INTEGER NOT NULL DEFAULT 0 CHECK(backup_cap >= 0)"); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, "computer_storage_copy_operations", "authority_revoked_ns", "INTEGER"); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, "computer_storage_copy_operations", "authority_revocation_receipt_json", "BLOB"); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, "computer_storage_copy_operations", "retirement_acknowledgement_key", "TEXT"); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, "computer_storage_copy_operations", "retirement_acknowledgement_hash", "TEXT"); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, "computer_storage_copy_operations", "failure_code", "TEXT NOT NULL DEFAULT ''"); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, "computer_storage_copy_operations", "preparation_outcome_json", "BLOB"); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, "computer_storage_copy_operations", "preparation_acknowledgement_key", "TEXT"); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, "computer_storage_copy_operations", "preparation_acknowledgement_hash", "TEXT"); err != nil {
		return err
	}
	for _, column := range []struct{ name, definition string }{
		{"export_id", "TEXT NOT NULL DEFAULT ''"},
		{"external_path", "TEXT NOT NULL DEFAULT ''"},
		{"manifest_digest", "TEXT NOT NULL DEFAULT ''"},
		{"source_spec_json", "BLOB NOT NULL DEFAULT X''"},
		{"source_spec_hash", "TEXT NOT NULL DEFAULT ''"},
		{"actor", "TEXT NOT NULL DEFAULT ''"},
	} {
		if err := s.ensureColumn(ctx, "computer_storage_copy_operations", column.name, column.definition); err != nil {
			return err
		}
	}
	if err := s.migrateComputerStorageCopyConstraints(ctx); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, "computer_job_projections", "chown", "INTEGER NOT NULL DEFAULT 0 CHECK(chown IN (0, 1))"); err != nil {
		return err
	}
	// The image's Seat label belongs to the projection that carries the image
	// (#1155); rows from before it read 0, an image without Seat support. It is
	// declared only here so a fresh store and an upgraded one share its DDL.
	if err := s.ensureColumn(ctx, "computer_job_projections", "image_seat_places", "INTEGER NOT NULL DEFAULT 0 CHECK(image_seat_places BETWEEN 0 AND 4)"); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, "computer_storage_resets", "resume_desired_running", "INTEGER NOT NULL DEFAULT 0 CHECK(resume_desired_running IN (0, 1))"); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, "computer_storage_resets", "cleanup_quarantine_json", "BLOB"); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, "computer_storage_copy_operations", "cleanup_quarantine_json", "BLOB"); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, "service_removals", "cleanup_quarantine_json", "BLOB"); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, "service_removals", "cleanup_status", "TEXT NOT NULL DEFAULT 'pending' CHECK(cleanup_status IN ('pending', 'quarantined', 'acknowledged'))"); err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE service_removals SET cleanup_status='acknowledged'
		WHERE cleanup_acknowledgement_key IS NOT NULL AND cleanup_status='pending'`); err != nil {
		return fmt.Errorf("l1: backfill service removal cleanup status: %w", err)
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE service_removals SET cleanup_status='quarantined'
		WHERE cleanup_quarantine_json IS NOT NULL AND cleanup_acknowledgement_key IS NULL AND cleanup_status='pending'`); err != nil {
		return fmt.Errorf("l1: backfill quarantined service removal cleanup status: %w", err)
	}
	// The stalled outcome widens two CHECK constraints, so the rebuild has to
	// run before the columns that carry its evidence are added: it copies the
	// durable table as sqlite_master still describes it.
	if err := s.migrateServiceRemovalStallConstraints(ctx); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, "service_removals", "stall_evidence_json", "BLOB"); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, "service_removals", "stall_acknowledgement_key", "TEXT"); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, "service_removals", "stall_acknowledgement_hash", "TEXT"); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, "service_removals", "stalled_ns", "INTEGER"); err != nil {
		return err
	}
	for _, column := range []struct{ name, definition string }{
		{"cleanup_acknowledgement_key", "TEXT"}, {"cleanup_acknowledgement_hash", "TEXT"},
		{"stall_evidence_json", "BLOB"}, {"stall_acknowledgement_key", "TEXT"},
		{"stall_acknowledgement_hash", "TEXT"}, {"stalled_ns", "INTEGER"},
	} {
		if err := s.ensureColumn(ctx, "service_tombstones", column.name, column.definition); err != nil {
			return err
		}
	}
	if err := s.migrateComputerResetConstraints(ctx); err != nil {
		return err
	}
	if err := s.migrateComputerAbortConstraints(ctx); err != nil {
		return err
	}
	for _, column := range []struct{ name, definition string }{
		{"failure_code", "TEXT NOT NULL DEFAULT ''"}, {"completed_ns", "INTEGER"},
	} {
		if err := s.ensureColumn(ctx, "computer_storage_resets", column.name, column.definition); err != nil {
			return err
		}
	}
	if err := s.migrateStorageOperationFailureConstraints(ctx); err != nil {
		return err
	}
	if err := s.migrateBackupDigestConstraint(ctx); err != nil {
		return err
	}
	// Create these after the Backup table migration, which can rebuild it.
	// The leading ownership columns index all history reads; status and copy
	// ID additionally bound operator decisions to retained/available records
	// and avoid sorting copies. Removed copies need an unconditional index.
	if _, err := s.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS backup_listing_order (
 ordinal INTEGER PRIMARY KEY AUTOINCREMENT,
 backup_id TEXT NOT NULL UNIQUE REFERENCES backups(backup_id) ON DELETE CASCADE
);
CREATE TRIGGER IF NOT EXISTS backup_listing_insert AFTER INSERT ON backups
 BEGIN INSERT INTO backup_listing_order(backup_id) VALUES(NEW.backup_id); END;
INSERT INTO backup_listing_order(backup_id) SELECT backup_id FROM backups
 WHERE backup_id NOT IN (SELECT backup_id FROM backup_listing_order) ORDER BY created_ns, backup_id;
CREATE INDEX IF NOT EXISTS backups_computer_creation ON backups(computer_id, created_ns, backup_id);
CREATE INDEX IF NOT EXISTS backups_computer_status
		ON backups(computer_id, status, backup_id);
		CREATE INDEX IF NOT EXISTS backup_copies_backup_id
		ON backup_copies(backup_id, copy_id);`); err != nil {
		return fmt.Errorf("l1: ensure Backup ownership indexes: %w", err)
	}
	if err := s.migrateOwedRevocationSettlementConstraint(ctx); err != nil {
		return err
	}
	for _, column := range []struct{ name, definition string }{
		{"destination_computer_id", "TEXT REFERENCES computers(computer_id)"},
		{"destination_storage_id", "TEXT"},
		{"destination_generation", "INTEGER CHECK(destination_generation > 0)"},
	} {
		if err := s.ensureColumn(ctx, "storage_provenance", column.name, column.definition); err != nil {
			return err
		}
	}
	if err := s.ensureColumn(ctx, "computers", "removal_outcome", "TEXT NOT NULL DEFAULT '' CHECK(removal_outcome IN ('', 'removal_pending', 'removed_reduced', 'removed_verified'))"); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, "computer_custody_exports", "failure_code", "TEXT NOT NULL DEFAULT ''"); err != nil {
		return err
	}
	if err := s.migrateCustodyExportConstraints(ctx); err != nil {
		return err
	}
	if err := s.migrateStorageProvenanceConstraints(ctx); err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS storage_provenance_source ON storage_provenance(source_storage_id);
 CREATE INDEX IF NOT EXISTS storage_provenance_target ON storage_provenance(destination_storage_id);
 CREATE UNIQUE INDEX IF NOT EXISTS storage_provenance_backup_origin
		ON storage_provenance(backup_id) WHERE kind='backup';
		DROP INDEX IF EXISTS storage_provenance_destination;
		CREATE UNIQUE INDEX storage_provenance_destination
		ON storage_provenance(destination_storage_id, destination_generation) WHERE kind IN ('restore', 'clone', 'import');
 CREATE TABLE IF NOT EXISTS provenance_listing_order (
  ordinal INTEGER PRIMARY KEY AUTOINCREMENT,
  provenance_id TEXT NOT NULL UNIQUE REFERENCES storage_provenance(provenance_id) ON DELETE CASCADE
 );
 CREATE TRIGGER IF NOT EXISTS provenance_listing_insert AFTER INSERT ON storage_provenance
  BEGIN INSERT INTO provenance_listing_order(provenance_id) VALUES(NEW.provenance_id); END;
 INSERT INTO provenance_listing_order(provenance_id) SELECT provenance_id FROM storage_provenance
  WHERE provenance_id NOT IN (SELECT provenance_id FROM provenance_listing_order) ORDER BY created_ns, provenance_id;
 CREATE TABLE IF NOT EXISTS generation_listing_order (
  ordinal INTEGER PRIMARY KEY AUTOINCREMENT, computer_id TEXT NOT NULL, storage_generation INTEGER NOT NULL,
  UNIQUE(computer_id, storage_generation),
  FOREIGN KEY(computer_id, storage_generation) REFERENCES computer_storage_generations(computer_id, storage_generation) ON DELETE CASCADE
 );
 CREATE TRIGGER IF NOT EXISTS generation_listing_insert AFTER INSERT ON computer_storage_generations
  BEGIN INSERT INTO generation_listing_order(computer_id,storage_generation) VALUES(NEW.computer_id,NEW.storage_generation); END;
 INSERT INTO generation_listing_order(computer_id,storage_generation) SELECT computer_id,storage_generation FROM computer_storage_generations g
  WHERE NOT EXISTS(SELECT 1 FROM generation_listing_order o WHERE o.computer_id=g.computer_id AND o.storage_generation=g.storage_generation)
  ORDER BY computer_id,storage_generation;
 CREATE TABLE IF NOT EXISTS custody_export_listing_order (
  ordinal INTEGER PRIMARY KEY AUTOINCREMENT, export_id TEXT NOT NULL UNIQUE REFERENCES computer_custody_exports(export_id) ON DELETE CASCADE
 );
 CREATE TRIGGER IF NOT EXISTS custody_export_listing_insert AFTER INSERT ON computer_custody_exports
  BEGIN INSERT INTO custody_export_listing_order(export_id) VALUES(NEW.export_id); END;
 INSERT INTO custody_export_listing_order(export_id) SELECT export_id FROM computer_custody_exports
  WHERE export_id NOT IN (SELECT export_id FROM custody_export_listing_order) ORDER BY requested_ns,export_id;
 CREATE INDEX IF NOT EXISTS custody_export_listing_key ON computer_custody_exports(computer_id,requested_ns,export_id);`); err != nil {
		return fmt.Errorf("l1: ensure Storage provenance indexes: %w", err)
	}
	for _, column := range []struct{ name, definition string }{
		{"seat_limit", "INTEGER NOT NULL DEFAULT 0 CHECK(seat_limit >= 0)"},
		{"idle_action", "TEXT NOT NULL DEFAULT 'nothing' CHECK(idle_action IN ('delete', 'stop', 'nothing'))"},
		{"network", "TEXT NOT NULL DEFAULT 'internet' CHECK(network IN ('internet', 'none'))"},
		{"seat_request_made", "INTEGER NOT NULL DEFAULT 0 CHECK(seat_request_made IN (0, 1))"},
		{"submit_enabled", "INTEGER NOT NULL DEFAULT 0 CHECK(submit_enabled IN (0, 1))"},
		{"submit_intent_revision", "INTEGER NOT NULL DEFAULT 0 CHECK(submit_intent_revision >= 0)"},
		{"submit_max_inflight", "INTEGER NOT NULL DEFAULT 20 CHECK(submit_max_inflight > 0)"},
		{"submit_policy_revision", "INTEGER NOT NULL DEFAULT 0 CHECK(submit_policy_revision >= 0)"},
	} {
		if err := s.ensureColumn(ctx, "computers", column.name, column.definition); err != nil {
			return err
		}
	}
	if err := s.ensureColumn(ctx, "computer_reimage_operations", "preflight_refusals",
		"INTEGER NOT NULL DEFAULT 0 CHECK(preflight_refusals >= 0)"); err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, `INSERT OR IGNORE INTO computer_storage_generations(
		computer_id, storage_id, storage_generation, disk_bytes, phase, created_ns
	) SELECT c.computer_id, c.storage_id, c.storage_generation,
		CAST(json_extract(j.spec_json, '$.execution.oci.computer.disk_bytes') AS INTEGER),
		'current', c.created_ns
	FROM computers c JOIN jobs j ON j.job_id=c.current_job_id`); err != nil {
		return fmt.Errorf("l1: backfill Computer Storage generations: %w", err)
	}
	if _, err := s.db.ExecContext(ctx, `UPDATE computers SET desired_disk_bytes=COALESCE((
		SELECT CAST(json_extract(j.spec_json, '$.execution.oci.computer.disk_bytes') AS INTEGER)
		FROM jobs j WHERE j.job_id=computers.current_job_id
	), desired_disk_bytes) WHERE desired_disk_bytes=1`); err != nil {
		return fmt.Errorf("l1: backfill Computer desired disk budget: %w", err)
	}
	return s.initializeSecretScrub(ctx)
}

func (s *Store) ensureColumn(ctx context.Context, table, column, definition string) error {
	rows, err := s.db.QueryContext(ctx, "PRAGMA table_info("+table+")")
	if err != nil {
		return fmt.Errorf("l1: inspect %s columns: %w", table, err)
	}
	found := false
	for rows.Next() {
		var ordinal, notNull, primaryKey int
		var name, dataType string
		var defaultValue any
		if err := rows.Scan(&ordinal, &name, &dataType, &notNull, &defaultValue, &primaryKey); err != nil {
			rows.Close()
			return fmt.Errorf("l1: inspect %s column: %w", table, err)
		}
		found = found || name == column
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("l1: close %s column inspection: %w", table, err)
	}
	if found {
		return nil
	}
	if _, err := s.db.ExecContext(ctx, "ALTER TABLE "+table+" ADD COLUMN "+column+" "+definition); err != nil {
		return fmt.Errorf("l1: add %s.%s: %w", table, column, err)
	}
	return nil
}

func sqliteTableColumns(ctx context.Context, q queryer, table string) ([]string, error) {
	rows, err := q.QueryContext(ctx, "PRAGMA table_info("+table+")")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	columns := []string{}
	for rows.Next() {
		var ordinal, notNull, primaryKey int
		var name, dataType string
		var defaultValue any
		if err := rows.Scan(&ordinal, &name, &dataType, &notNull, &defaultValue, &primaryKey); err != nil {
			return nil, err
		}
		columns = append(columns, name)
	}
	return columns, rows.Err()
}

func quoteSQLiteIdentifier(value string) string {
	return `"` + strings.ReplaceAll(value, `"`, `""`) + `"`
}

func migratedSQLiteCreateTable(sourceSQL, targetTable string, replacements map[string]string) (string, error) {
	open := strings.Index(sourceSQL, "(")
	if open < 0 {
		return "", fmt.Errorf("SQLite table definition has no column list")
	}
	migrated := "CREATE TABLE " + quoteSQLiteIdentifier(targetTable) + " " + sourceSQL[open:]
	for old, replacement := range replacements {
		if !strings.Contains(migrated, old) {
			return "", fmt.Errorf("SQLite table definition lacks expected constraint %q", old)
		}
		migrated = strings.Replace(migrated, old, replacement, 1)
	}
	return migrated, nil
}

func copySQLiteTableColumns(ctx context.Context, tx *sql.Tx, sourceTable, targetTable string) error {
	columns, err := sqliteTableColumns(ctx, tx, sourceTable)
	if err != nil {
		return err
	}
	if len(columns) == 0 {
		return fmt.Errorf("SQLite table %s has no columns", sourceTable)
	}
	quoted := make([]string, len(columns))
	for index, column := range columns {
		quoted[index] = quoteSQLiteIdentifier(column)
	}
	columnList := strings.Join(quoted, ", ")
	_, err = tx.ExecContext(ctx, "INSERT INTO "+quoteSQLiteIdentifier(targetTable)+" ("+columnList+") SELECT "+columnList+" FROM "+quoteSQLiteIdentifier(sourceTable))
	return err
}

func copySQLiteTableColumnsReplacingText(ctx context.Context, tx *sql.Tx, sourceTable, targetTable, column, oldValue, newValue string) error {
	columns, err := sqliteTableColumns(ctx, tx, sourceTable)
	if err != nil {
		return err
	}
	if len(columns) == 0 {
		return fmt.Errorf("SQLite table %s has no columns", sourceTable)
	}
	quoted := make([]string, len(columns))
	selected := make([]string, len(columns))
	found := false
	for index, name := range columns {
		quoted[index] = quoteSQLiteIdentifier(name)
		selected[index] = quoted[index]
		if name == column {
			selected[index] = "CASE " + quoted[index] + " WHEN ? THEN ? ELSE " + quoted[index] + " END"
			found = true
		}
	}
	if !found {
		return fmt.Errorf("SQLite table %s has no column %s", sourceTable, column)
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO "+quoteSQLiteIdentifier(targetTable)+" ("+strings.Join(quoted, ", ")+") SELECT "+strings.Join(selected, ", ")+" FROM "+quoteSQLiteIdentifier(sourceTable), oldValue, newValue)
	return err
}

// migrateServiceRemovalStallConstraints widens the two removal CHECK
// constraints written before a removal could end without proof. A durable
// database created earlier admits only the three outcomes that claim
// something, so a stalled declaration would be refused by the schema rather
// than by the contract. CREATE TABLE IF NOT EXISTS cannot change a CHECK, so
// both tables are rebuilt in one transaction; every existing row keeps its
// value, and rows are copied before the stall evidence columns are added.
func (s *Store) migrateServiceRemovalStallConstraints(ctx context.Context) error {
	connection, err := s.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("l1: acquire SQLite schema migration connection: %w", err)
	}
	defer connection.Close()
	var removalsSQL, tombstonesSQL string
	if err := connection.QueryRowContext(ctx, `SELECT sql FROM sqlite_master WHERE type='table' AND name='service_removals'`).
		Scan(&removalsSQL); err != nil {
		return fmt.Errorf("l1: inspect service removal schema: %w", err)
	}
	if err := connection.QueryRowContext(ctx, `SELECT sql FROM sqlite_master WHERE type='table' AND name='service_tombstones'`).
		Scan(&tombstonesSQL); err != nil {
		return fmt.Errorf("l1: inspect service tombstone schema: %w", err)
	}
	const (
		oldRemovalStatuses  = "'removal_pending', 'agent_cleaned', 'removed_verified', 'forgotten_cleanup_unverified'"
		newRemovalStatuses  = oldRemovalStatuses + ", 'stalled_cleanup_unverified'"
		oldTombstoneOutcome = "'verified_removed', 'force_forgotten'"
		newTombstoneOutcome = oldTombstoneOutcome + ", 'cleanup_stalled'"
	)
	migrateRemovals := !strings.Contains(removalsSQL, "'stalled_cleanup_unverified'")
	migrateTombstones := !strings.Contains(tombstonesSQL, "'cleanup_stalled'")
	if !migrateRemovals && !migrateTombstones {
		return nil
	}
	if _, err := connection.ExecContext(ctx, "PRAGMA foreign_keys=OFF"); err != nil {
		return fmt.Errorf("l1: disable foreign keys for service removal stall migration: %w", err)
	}
	restored := false
	defer func() {
		if !restored {
			connection.ExecContext(context.Background(), "PRAGMA foreign_keys=ON")
		}
	}()
	transaction, err := connection.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("l1: begin service removal stall schema migration: %w", err)
	}
	defer transaction.Rollback()
	if migrateRemovals {
		createSQL, rewriteErr := migratedSQLiteCreateTable(removalsSQL, "service_removals_stall_migration",
			map[string]string{oldRemovalStatuses: newRemovalStatuses})
		if rewriteErr != nil {
			return fmt.Errorf("l1: rewrite widened service removal schema: %w", rewriteErr)
		}
		if _, err := transaction.ExecContext(ctx, createSQL); err != nil {
			return fmt.Errorf("l1: create widened service removal schema: %w", err)
		}
		if err := copySQLiteTableColumns(ctx, transaction, "service_removals", "service_removals_stall_migration"); err != nil {
			return fmt.Errorf("l1: copy service removals during migration: %w", err)
		}
		if _, err := transaction.ExecContext(ctx, `DROP TABLE service_removals`); err != nil {
			return fmt.Errorf("l1: replace old service removal schema: %w", err)
		}
		if _, err := transaction.ExecContext(ctx, `ALTER TABLE service_removals_stall_migration RENAME TO service_removals`); err != nil {
			return fmt.Errorf("l1: publish widened service removal schema: %w", err)
		}
	}
	if migrateTombstones {
		createSQL, rewriteErr := migratedSQLiteCreateTable(tombstonesSQL, "service_tombstones_stall_migration",
			map[string]string{oldTombstoneOutcome: newTombstoneOutcome})
		if rewriteErr != nil {
			return fmt.Errorf("l1: rewrite widened service tombstone schema: %w", rewriteErr)
		}
		if _, err := transaction.ExecContext(ctx, createSQL); err != nil {
			return fmt.Errorf("l1: create widened service tombstone schema: %w", err)
		}
		if err := copySQLiteTableColumns(ctx, transaction, "service_tombstones", "service_tombstones_stall_migration"); err != nil {
			return fmt.Errorf("l1: copy service tombstones during migration: %w", err)
		}
		if _, err := transaction.ExecContext(ctx, `DROP TABLE service_tombstones`); err != nil {
			return fmt.Errorf("l1: replace old service tombstone schema: %w", err)
		}
		if _, err := transaction.ExecContext(ctx, `ALTER TABLE service_tombstones_stall_migration RENAME TO service_tombstones`); err != nil {
			return fmt.Errorf("l1: publish widened service tombstone schema: %w", err)
		}
	}
	if err := transaction.Commit(); err != nil {
		return fmt.Errorf("l1: commit service removal stall schema migration: %w", err)
	}
	// A rebuild that leaves this pooled connection with enforcement off, or
	// that silently orphaned a row, is not a successful migration. Restore and
	// prove it rather than trusting a deferred call whose error is discarded.
	if _, err := connection.ExecContext(ctx, "PRAGMA foreign_keys=ON"); err != nil {
		return fmt.Errorf("l1: restore foreign keys after service removal stall migration: %w", err)
	}
	restored = true
	violations, err := connection.QueryContext(ctx, "PRAGMA foreign_key_check")
	if err != nil {
		return fmt.Errorf("l1: verify foreign keys after service removal stall migration: %w", err)
	}
	defer violations.Close()
	if violations.Next() {
		return errors.New("l1: service removal stall migration left a foreign-key violation")
	}
	if err := violations.Err(); err != nil {
		return fmt.Errorf("l1: iterate foreign-key check after service removal stall migration: %w", err)
	}
	return nil
}

// migrateComputerResetConstraints widens the two CHECK constraints introduced
// before Storage reset existed. CREATE TABLE IF NOT EXISTS cannot change those
// constraints in an already durable L1 database.
func (s *Store) migrateComputerResetConstraints(ctx context.Context) error {
	connection, err := s.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("l1: acquire SQLite schema migration connection: %w", err)
	}
	defer connection.Close()
	var computersSQL, intentsSQL string
	if err := connection.QueryRowContext(ctx, `SELECT sql FROM sqlite_master WHERE type='table' AND name='computers'`).Scan(&computersSQL); err != nil {
		return fmt.Errorf("l1: inspect Computer schema: %w", err)
	}
	if err := connection.QueryRowContext(ctx, `SELECT sql FROM sqlite_master WHERE type='table' AND name='computer_intent_history'`).Scan(&intentsSQL); err != nil {
		return fmt.Errorf("l1: inspect Computer intent schema: %w", err)
	}
	migrateComputers := !strings.Contains(computersSQL, "'cloning'") || !strings.Contains(computersSQL, "'exporting'") ||
		!strings.Contains(computersSQL, "'importing'") || !strings.Contains(computersSQL, "'reimaging'") || !strings.Contains(computersSQL, "'growing'")
	migrateIntents := !strings.Contains(intentsSQL, "'clone'") || !strings.Contains(intentsSQL, "'reimage'") ||
		!strings.Contains(intentsSQL, "'custody_export'") || !strings.Contains(intentsSQL, "'custody_import'") ||
		!strings.Contains(intentsSQL, "'grow'") || !strings.Contains(intentsSQL, "'abort'")
	if !migrateComputers && !migrateIntents {
		return nil
	}
	if _, err := connection.ExecContext(ctx, "PRAGMA foreign_keys=OFF"); err != nil {
		return fmt.Errorf("l1: disable foreign keys for Computer reset migration: %w", err)
	}
	defer connection.ExecContext(context.Background(), "PRAGMA foreign_keys=ON")
	transaction, err := connection.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("l1: begin Computer reset schema migration: %w", err)
	}
	defer transaction.Rollback()
	if migrateComputers {
		oldPhaseConstraint := ""
		for _, candidate := range []string{
			"'stable', 'projecting', 'resetting', 'backing_up', 'restoring', 'cloning', 'exporting', 'importing', 'reimaging', 'growing', 'removing'",
			"'stable', 'projecting', 'resetting', 'backing_up', 'exporting', 'importing', 'reimaging', 'growing', 'removing'",
			"'stable', 'projecting', 'resetting', 'backing_up', 'reimaging', 'growing', 'restoring', 'cloning', 'removing'",
			"'stable', 'projecting', 'resetting', 'backing_up', 'restoring', 'cloning', 'reimaging', 'growing', 'removing'",
			"'stable', 'projecting', 'resetting', 'backing_up', 'restoring', 'cloning', 'removing'",
			"'stable', 'projecting', 'resetting', 'backing_up', 'reimaging', 'growing', 'removing'",
			"'stable', 'projecting', 'resetting', 'backing_up', 'reimaging', 'removing'",
			"'stable', 'projecting', 'resetting', 'backing_up', 'removing'",
			"'stable', 'projecting', 'resetting', 'removing'",
			"'stable', 'projecting', 'removing'",
		} {
			if strings.Contains(computersSQL, candidate) {
				oldPhaseConstraint = candidate
				break
			}
		}
		if oldPhaseConstraint == "" {
			return errors.New("l1: Computer phase constraint has an unknown durable shape")
		}
		createSQL, rewriteErr := migratedSQLiteCreateTable(computersSQL, "computers_reset_migration", map[string]string{
			oldPhaseConstraint: "'stable', 'projecting', 'resetting', 'backing_up', 'restoring', 'cloning', 'exporting', 'importing', 'reimaging', 'growing', 'removing'",
		})
		if rewriteErr != nil {
			return fmt.Errorf("l1: rewrite widened Computer schema: %w", rewriteErr)
		}
		if _, err := transaction.ExecContext(ctx, createSQL); err != nil {
			return fmt.Errorf("l1: create widened Computer schema: %w", err)
		}
		if err := copySQLiteTableColumns(ctx, transaction, "computers", "computers_reset_migration"); err != nil {
			return fmt.Errorf("l1: copy Computer authority during migration: %w", err)
		}
		if _, err := transaction.ExecContext(ctx, `DROP TABLE computers`); err != nil {
			return fmt.Errorf("l1: replace old Computer schema: %w", err)
		}
		if _, err := transaction.ExecContext(ctx, `ALTER TABLE computers_reset_migration RENAME TO computers`); err != nil {
			return fmt.Errorf("l1: publish widened Computer schema: %w", err)
		}
		if _, err := transaction.ExecContext(ctx, `CREATE INDEX computers_binding ON computers(bound_node_id, desired_state)`); err != nil {
			return fmt.Errorf("l1: restore Computer binding index: %w", err)
		}
	}
	if migrateIntents {
		oldOperationConstraint := ""
		for _, candidate := range []string{
			"'create', 'start', 'stop', 'restart', 'remove', 'project', 'reset', 'backup_create', 'backup_cap', 'restore', 'clone', 'custody_export', 'custody_import', 'reimage', 'grow', 'abort'",
			"'create', 'start', 'stop', 'restart', 'remove', 'project', 'reset', 'backup_create', 'backup_cap', 'custody_export', 'custody_import', 'reimage', 'grow', 'abort'",
			"'create', 'start', 'stop', 'restart', 'remove', 'project', 'reset', 'backup_create', 'backup_cap', 'reimage', 'grow', 'abort', 'restore', 'clone'",
			"'create', 'start', 'stop', 'restart', 'remove', 'project', 'reset', 'backup_create', 'backup_cap', 'restore', 'clone', 'reimage', 'grow', 'abort'",
			"'create', 'start', 'stop', 'restart', 'remove', 'project', 'reset', 'backup_create', 'backup_cap', 'restore', 'clone'",
			"'create', 'start', 'stop', 'restart', 'remove', 'project', 'reset', 'backup_create', 'backup_cap', 'reimage', 'grow', 'abort'",
			"'create', 'start', 'stop', 'restart', 'remove', 'project', 'reset', 'backup_create', 'backup_cap', 'reimage'",
			"'create', 'start', 'stop', 'restart', 'remove', 'project', 'reset', 'backup_create', 'backup_cap'",
			"'create', 'start', 'stop', 'restart', 'remove', 'project', 'reset', 'backup_create'",
			"'create', 'start', 'stop', 'restart', 'remove', 'project', 'reset'",
			"'create', 'start', 'stop', 'restart', 'remove', 'project'",
		} {
			if strings.Contains(intentsSQL, candidate) {
				oldOperationConstraint = candidate
				break
			}
		}
		if oldOperationConstraint == "" {
			return errors.New("l1: Computer intent constraint has an unknown durable shape")
		}
		createSQL, rewriteErr := migratedSQLiteCreateTable(intentsSQL, "computer_intent_history_reset_migration", map[string]string{
			oldOperationConstraint: "'create', 'start', 'stop', 'restart', 'remove', 'project', 'reset', 'backup_create', 'backup_cap', 'restore', 'clone', 'custody_export', 'custody_import', 'reimage', 'grow', 'abort'",
		})
		if rewriteErr != nil {
			return fmt.Errorf("l1: rewrite widened Computer intent schema: %w", rewriteErr)
		}
		if _, err := transaction.ExecContext(ctx, createSQL); err != nil {
			return fmt.Errorf("l1: create widened Computer intent schema: %w", err)
		}
		if err := copySQLiteTableColumns(ctx, transaction, "computer_intent_history", "computer_intent_history_reset_migration"); err != nil {
			return fmt.Errorf("l1: copy Computer intents during migration: %w", err)
		}
		if _, err := transaction.ExecContext(ctx, `DROP TABLE computer_intent_history`); err != nil {
			return fmt.Errorf("l1: replace old Computer intent schema: %w", err)
		}
		if _, err := transaction.ExecContext(ctx, `ALTER TABLE computer_intent_history_reset_migration RENAME TO computer_intent_history`); err != nil {
			return fmt.Errorf("l1: publish widened Computer intent schema: %w", err)
		}
	}
	if err := transaction.Commit(); err != nil {
		return fmt.Errorf("l1: commit Computer reset schema migration: %w", err)
	}
	if _, err := connection.ExecContext(ctx, "PRAGMA foreign_keys=ON"); err != nil {
		return fmt.Errorf("l1: restore foreign keys after Computer reset migration: %w", err)
	}
	rows, err := connection.QueryContext(ctx, "PRAGMA foreign_key_check")
	if err != nil {
		return fmt.Errorf("l1: verify Computer reset schema migration: %w", err)
	}
	defer rows.Close()
	if rows.Next() {
		return errors.New("l1: Computer reset schema migration violated a foreign key")
	}
	return rows.Err()
}

// migrateComputerStorageCopyConstraints merges the import branch with the
// restore/clone ledger without assuming a fixed column list. Import source
// identities come from a portable custody manifest, so they intentionally do
// not require the exporting L1 database's Computer/Backup rows.
func (s *Store) migrateComputerStorageCopyConstraints(ctx context.Context) error {
	connection, err := s.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("l1: acquire Storage copy migration connection: %w", err)
	}
	defer connection.Close()
	var sourceSQL string
	if err := connection.QueryRowContext(ctx, `SELECT sql FROM sqlite_master WHERE type='table' AND name='computer_storage_copy_operations'`).Scan(&sourceSQL); err != nil {
		return fmt.Errorf("l1: inspect Storage copy schema: %w", err)
	}
	if strings.Contains(sourceSQL, "'import'") && !strings.Contains(sourceSQL, "destination_computer_id TEXT NOT NULL REFERENCES") &&
		!strings.Contains(sourceSQL, "job_id TEXT NOT NULL REFERENCES") {
		return nil
	}
	if _, err := connection.ExecContext(ctx, "PRAGMA foreign_keys=OFF"); err != nil {
		return fmt.Errorf("l1: disable foreign keys for Storage copy migration: %w", err)
	}
	defer connection.ExecContext(context.Background(), "PRAGMA foreign_keys=ON")
	tx, err := connection.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("l1: begin Storage copy migration: %w", err)
	}
	defer tx.Rollback()
	replacements := map[string]string{}
	for oldValue, newValue := range map[string]string{
		"operation IN ('restore', 'clone')": "operation IN ('restore', 'clone', 'import')",
		"destination_computer_id TEXT NOT NULL REFERENCES computers(computer_id) ON DELETE CASCADE": "destination_computer_id TEXT NOT NULL",
		"source_computer_id TEXT NOT NULL REFERENCES computers(computer_id)":                        "source_computer_id TEXT NOT NULL",
		"backup_id TEXT NOT NULL REFERENCES backups(backup_id)":                                     "backup_id TEXT NOT NULL",
		"copy_id TEXT NOT NULL REFERENCES backup_copies(copy_id)":                                   "copy_id TEXT NOT NULL",
		"job_id TEXT NOT NULL REFERENCES jobs(job_id)":                                              "job_id TEXT NOT NULL",
	} {
		if strings.Contains(sourceSQL, oldValue) {
			replacements[oldValue] = newValue
		}
	}
	createSQL, err := migratedSQLiteCreateTable(sourceSQL, "computer_storage_copy_operations_import_migration", replacements)
	if err != nil {
		return fmt.Errorf("l1: rewrite Storage copy schema: %w", err)
	}
	if _, err := tx.ExecContext(ctx, createSQL); err != nil {
		return fmt.Errorf("l1: create widened Storage copy schema: %w", err)
	}
	if err := copySQLiteTableColumns(ctx, tx, "computer_storage_copy_operations", "computer_storage_copy_operations_import_migration"); err != nil {
		return fmt.Errorf("l1: copy Storage operations during migration: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DROP TABLE computer_storage_copy_operations;
		ALTER TABLE computer_storage_copy_operations_import_migration RENAME TO computer_storage_copy_operations;
		CREATE UNIQUE INDEX computer_storage_copy_active ON computer_storage_copy_operations(destination_computer_id)
		WHERE status IN ('reserved', 'prepared', 'published')`); err != nil {
		return fmt.Errorf("l1: publish widened Storage copy schema: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("l1: commit Storage copy migration: %w", err)
	}
	if _, err := connection.ExecContext(ctx, "PRAGMA foreign_keys=ON"); err != nil {
		return fmt.Errorf("l1: restore foreign keys after Storage copy migration: %w", err)
	}
	return nil
}

func (s *Store) migrateCustodyExportConstraints(ctx context.Context) error {
	connection, err := s.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("l1: acquire Custody export migration connection: %w", err)
	}
	defer connection.Close()
	var sourceSQL string
	if err := connection.QueryRowContext(ctx, `SELECT sql FROM sqlite_master WHERE type='table' AND name='computer_custody_exports'`).Scan(&sourceSQL); err != nil {
		return fmt.Errorf("l1: inspect Custody export schema: %w", err)
	}
	const availableConstraint = "status IN ('planned', 'available', 'failed', 'superseded')"
	const exportedConstraint = "status IN ('planned', 'exported', 'failed', 'superseded')"
	const legacyConstraint = "status IN ('planned', 'exported', 'superseded')"
	externalPathUnique := strings.Contains(sourceSQL, "external_path TEXT NOT NULL UNIQUE")
	if strings.Contains(sourceSQL, availableConstraint) && !externalPathUnique {
		_, err := connection.ExecContext(ctx, `CREATE UNIQUE INDEX IF NOT EXISTS custody_export_event_path
			ON computer_custody_exports(external_path, export_id)`)
		return err
	}
	replacements := make(map[string]string, 2)
	switch {
	case strings.Contains(sourceSQL, exportedConstraint):
		replacements[exportedConstraint] = availableConstraint
	case strings.Contains(sourceSQL, legacyConstraint):
		replacements[legacyConstraint] = availableConstraint
	case !strings.Contains(sourceSQL, availableConstraint):
		return fmt.Errorf("l1: rewrite Custody export schema: unrecognized status constraint")
	}
	if externalPathUnique {
		replacements["external_path TEXT NOT NULL UNIQUE"] = "external_path TEXT NOT NULL"
	}
	if _, err := connection.ExecContext(ctx, "PRAGMA foreign_keys=OFF"); err != nil {
		return err
	}
	defer connection.ExecContext(context.Background(), "PRAGMA foreign_keys=ON")
	tx, err := connection.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	createSQL, err := migratedSQLiteCreateTable(sourceSQL, "computer_custody_exports_availability_migration", replacements)
	if err != nil {
		return fmt.Errorf("l1: rewrite Custody export schema: %w", err)
	}
	if _, err := tx.ExecContext(ctx, createSQL); err != nil {
		return fmt.Errorf("l1: create widened Custody export schema: %w", err)
	}
	if err := copySQLiteTableColumnsReplacingText(ctx, tx, "computer_custody_exports", "computer_custody_exports_availability_migration", "status", "exported", "available"); err != nil {
		return fmt.Errorf("l1: copy Custody exports during migration: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DROP TABLE computer_custody_exports;
		ALTER TABLE computer_custody_exports_availability_migration RENAME TO computer_custody_exports;
		CREATE INDEX custody_exports_storage ON computer_custody_exports(source_storage_id, source_generation);
		CREATE UNIQUE INDEX custody_export_event_path ON computer_custody_exports(external_path, export_id)`); err != nil {
		return fmt.Errorf("l1: publish widened Custody export schema: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("l1: commit Custody export migration: %w", err)
	}
	_, err = connection.ExecContext(ctx, "PRAGMA foreign_keys=ON")
	return err
}

// migrateOwedRevocationSettlementConstraint admits the host_dead settlement
// on a database created before it. The rebuild drops the table's indexes and
// immutability triggers with it, so it recreates them in the same
// transaction.
func (s *Store) migrateOwedRevocationSettlementConstraint(ctx context.Context) error {
	var sourceSQL string
	if err := s.db.QueryRowContext(ctx, `SELECT sql FROM sqlite_master WHERE type='table' AND name='computer_owed_revocations'`).Scan(&sourceSQL); err != nil {
		return fmt.Errorf("l1: inspect owed Computer revocation schema: %w", err)
	}
	if strings.Contains(sourceSQL, "'host_dead'") {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("l1: begin owed Computer revocation settlement migration: %w", err)
	}
	defer tx.Rollback()
	createSQL, err := migratedSQLiteCreateTable(sourceSQL, "computer_owed_revocations_settlement_migration", map[string]string{
		"'no_run_ledger')": "'no_run_ledger', 'host_dead')",
	})
	if err != nil {
		return fmt.Errorf("l1: rewrite owed Computer revocation schema: %w", err)
	}
	if _, err := tx.ExecContext(ctx, createSQL); err != nil {
		return fmt.Errorf("l1: create owed Computer revocation schema: %w", err)
	}
	if err := copySQLiteTableColumns(ctx, tx, "computer_owed_revocations", "computer_owed_revocations_settlement_migration"); err != nil {
		return fmt.Errorf("l1: copy owed Computer revocations during settlement migration: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DROP TABLE computer_owed_revocations;
ALTER TABLE computer_owed_revocations_settlement_migration RENAME TO computer_owed_revocations;
CREATE INDEX IF NOT EXISTS computer_owed_revocations_computer
  ON computer_owed_revocations(computer_id, revocation_id) WHERE settled_ns IS NULL;
CREATE INDEX IF NOT EXISTS computer_owed_revocations_host
  ON computer_owed_revocations(host_node_id, revocation_id) WHERE settled_ns IS NULL;
CREATE TRIGGER IF NOT EXISTS computer_owed_revocations_settled_immutable
BEFORE UPDATE ON computer_owed_revocations WHEN OLD.settled_ns IS NOT NULL
BEGIN SELECT RAISE(ABORT, 'a settled Computer revocation is immutable'); END;
CREATE TRIGGER IF NOT EXISTS computer_owed_revocations_no_delete
BEFORE DELETE ON computer_owed_revocations BEGIN SELECT RAISE(ABORT, 'Computer revocation audit is immutable'); END;`); err != nil {
		return fmt.Errorf("l1: replace owed Computer revocation schema: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("l1: commit owed Computer revocation settlement migration: %w", err)
	}
	return nil
}

func (s *Store) migrateBackupDigestConstraint(ctx context.Context) error {
	connection, err := s.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("l1: acquire Backup digest migration connection: %w", err)
	}
	defer connection.Close()
	var sourceSQL string
	if err := connection.QueryRowContext(ctx, `SELECT sql FROM sqlite_master WHERE type='table' AND name='backups'`).Scan(&sourceSQL); err != nil {
		return fmt.Errorf("l1: inspect Backup schema: %w", err)
	}
	if strings.Contains(sourceSQL, "substr(content_digest,1,7)='sha256:'") {
		return nil
	}
	if _, err := connection.ExecContext(ctx, "PRAGMA foreign_keys=OFF"); err != nil {
		return err
	}
	defer connection.ExecContext(context.Background(), "PRAGMA foreign_keys=ON")
	tx, err := connection.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("l1: begin Backup digest migration: %w", err)
	}
	defer tx.Rollback()
	createSQL, err := migratedSQLiteCreateTable(sourceSQL, "backups_digest_migration", map[string]string{
		"content_digest TEXT NOT NULL": "content_digest TEXT NOT NULL CHECK(substr(content_digest,1,7)='sha256:' AND length(content_digest)=71 AND substr(content_digest,8) NOT GLOB '*[^0-9a-f]*')",
	})
	if err != nil {
		return fmt.Errorf("l1: rewrite Backup digest schema: %w", err)
	}
	if _, err := tx.ExecContext(ctx, createSQL); err != nil {
		return fmt.Errorf("l1: create Backup digest schema: %w", err)
	}
	if err := copySQLiteTableColumns(ctx, tx, "backups", "backups_digest_migration"); err != nil {
		return fmt.Errorf("l1: copy Backups during digest migration: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DROP TABLE backups`); err != nil {
		return fmt.Errorf("l1: replace Backup digest schema: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `ALTER TABLE backups_digest_migration RENAME TO backups`); err != nil {
		return fmt.Errorf("l1: publish Backup digest schema: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("l1: commit Backup digest migration: %w", err)
	}
	if _, err := connection.ExecContext(ctx, "PRAGMA foreign_keys=ON"); err != nil {
		return err
	}
	rows, err := connection.QueryContext(ctx, "PRAGMA foreign_key_check")
	if err != nil {
		return err
	}
	defer rows.Close()
	if rows.Next() {
		return errors.New("l1: Backup digest migration violated a foreign key")
	}
	return rows.Err()
}

// migrateStorageProvenanceConstraints widens the immutable provenance record
// without naming a fixed legacy column list. That preserves columns added by
// a newer binary when an older durable database is reopened.
func (s *Store) migrateStorageProvenanceConstraints(ctx context.Context) error {
	connection, err := s.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("l1: acquire Storage provenance migration connection: %w", err)
	}
	defer connection.Close()
	var sourceSQL string
	if err := connection.QueryRowContext(ctx, `SELECT sql FROM sqlite_master WHERE type='table' AND name='storage_provenance'`).Scan(&sourceSQL); err != nil {
		return fmt.Errorf("l1: inspect Storage provenance schema: %w", err)
	}
	if strings.Contains(sourceSQL, "'import'") && !strings.Contains(sourceSQL, "backup_id TEXT NOT NULL UNIQUE") &&
		!strings.Contains(sourceSQL, "backup_id TEXT NOT NULL REFERENCES") {
		return nil
	}
	if _, err := connection.ExecContext(ctx, "PRAGMA foreign_keys=OFF"); err != nil {
		return fmt.Errorf("l1: disable foreign keys for Storage provenance migration: %w", err)
	}
	defer connection.ExecContext(context.Background(), "PRAGMA foreign_keys=ON")
	tx, err := connection.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("l1: begin Storage provenance migration: %w", err)
	}
	defer tx.Rollback()
	oldKindConstraint := "kind='backup'"
	for _, candidate := range []string{"kind IN ('backup', 'restore', 'clone', 'export', 'import')", "kind IN ('backup', 'restore', 'clone')", "kind='backup'"} {
		if strings.Contains(sourceSQL, candidate) {
			oldKindConstraint = candidate
			break
		}
	}
	replacements := map[string]string{oldKindConstraint: "kind IN ('backup', 'restore', 'clone', 'export', 'import')"}
	if strings.Contains(sourceSQL, "backup_id TEXT NOT NULL UNIQUE REFERENCES backups(backup_id)") {
		replacements["backup_id TEXT NOT NULL UNIQUE REFERENCES backups(backup_id)"] = "backup_id TEXT NOT NULL"
	}
	if strings.Contains(sourceSQL, "backup_id TEXT NOT NULL REFERENCES backups(backup_id)") {
		replacements["backup_id TEXT NOT NULL REFERENCES backups(backup_id)"] = "backup_id TEXT NOT NULL"
	}
	createSQL, err := migratedSQLiteCreateTable(sourceSQL, "storage_provenance_copy_migration", replacements)
	if err != nil {
		return fmt.Errorf("l1: rewrite Storage provenance schema: %w", err)
	}
	if _, err := tx.ExecContext(ctx, createSQL); err != nil {
		return fmt.Errorf("l1: create widened Storage provenance schema: %w", err)
	}
	if err := copySQLiteTableColumns(ctx, tx, "storage_provenance", "storage_provenance_copy_migration"); err != nil {
		return fmt.Errorf("l1: copy Storage provenance during migration: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DROP TABLE storage_provenance`); err != nil {
		return fmt.Errorf("l1: replace Storage provenance schema: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `ALTER TABLE storage_provenance_copy_migration RENAME TO storage_provenance`); err != nil {
		return fmt.Errorf("l1: publish widened Storage provenance schema: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `CREATE UNIQUE INDEX storage_provenance_backup_origin ON storage_provenance(backup_id) WHERE kind='backup'`); err != nil {
		return fmt.Errorf("l1: restore Backup provenance index: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `CREATE UNIQUE INDEX storage_provenance_destination ON storage_provenance(destination_storage_id, destination_generation) WHERE kind IN ('restore', 'clone', 'import')`); err != nil {
		return fmt.Errorf("l1: restore destination provenance index: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("l1: commit Storage provenance migration: %w", err)
	}
	if _, err := connection.ExecContext(ctx, "PRAGMA foreign_keys=ON"); err != nil {
		return fmt.Errorf("l1: restore foreign keys after Storage provenance migration: %w", err)
	}
	return nil
}

// migrateStorageOperationFailureConstraints widens the two Storage operation
// status CHECKs for the failure budget (#1608): a reset can end `failed`, and a
// reset or restore that published but cannot delete its predecessor ends
// `cleanup_owed`. CREATE TABLE IF NOT EXISTS cannot change a CHECK, so each
// table is rebuilt once, copying every column as sqlite_master describes it.
// The rebuild drops each table's partial index; both are recreated listing
// only the live statuses, so a `failed` or `cleanup_owed` row never blocks
// the next operation of its Computer.
func (s *Store) migrateStorageOperationFailureConstraints(ctx context.Context) error {
	tables := []struct {
		name, oldStatus, newStatus, index string
	}{
		{
			name:      "computer_storage_resets",
			oldStatus: "status IN ('reserved', 'prepared', 'published', 'retired', 'superseded')",
			newStatus: "status IN ('reserved', 'prepared', 'published', 'retired', 'failed', 'cleanup_owed', 'superseded')",
			index: `CREATE UNIQUE INDEX computer_storage_reset_active ON computer_storage_resets(computer_id)
				WHERE status IN ('reserved', 'prepared', 'published')`,
		},
		{
			name:      "computer_storage_copy_operations",
			oldStatus: "status IN ('reserved', 'prepared', 'published', 'retired', 'complete', 'failed', 'superseded')",
			newStatus: "status IN ('reserved', 'prepared', 'published', 'retired', 'complete', 'failed', 'cleanup_owed', 'superseded')",
			index: `CREATE UNIQUE INDEX computer_storage_copy_active ON computer_storage_copy_operations(destination_computer_id)
				WHERE status IN ('reserved', 'prepared', 'published')`,
		},
	}
	connection, err := s.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("l1: acquire Storage operation failure migration connection: %w", err)
	}
	defer connection.Close()
	sources := make([]string, len(tables))
	pending := false
	for index, table := range tables {
		if err := connection.QueryRowContext(ctx, `SELECT sql FROM sqlite_master WHERE type='table' AND name=?`,
			table.name).Scan(&sources[index]); err != nil {
			return fmt.Errorf("l1: inspect %s schema: %w", table.name, err)
		}
		pending = pending || !strings.Contains(sources[index], "'cleanup_owed'")
	}
	if !pending {
		return nil
	}
	if _, err := connection.ExecContext(ctx, "PRAGMA foreign_keys=OFF"); err != nil {
		return fmt.Errorf("l1: disable foreign keys for Storage operation failure migration: %w", err)
	}
	defer connection.ExecContext(context.Background(), "PRAGMA foreign_keys=ON")
	tx, err := connection.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("l1: begin Storage operation failure migration: %w", err)
	}
	defer tx.Rollback()
	for index, table := range tables {
		if strings.Contains(sources[index], "'cleanup_owed'") {
			continue
		}
		if !strings.Contains(sources[index], table.oldStatus) {
			return fmt.Errorf("l1: %s status constraint has an unknown durable shape", table.name)
		}
		migration := table.name + "_failure_migration"
		createSQL, err := migratedSQLiteCreateTable(sources[index], migration, map[string]string{table.oldStatus: table.newStatus})
		if err != nil {
			return fmt.Errorf("l1: rewrite %s schema: %w", table.name, err)
		}
		if _, err := tx.ExecContext(ctx, createSQL); err != nil {
			return fmt.Errorf("l1: create widened %s schema: %w", table.name, err)
		}
		if err := copySQLiteTableColumns(ctx, tx, table.name, migration); err != nil {
			return fmt.Errorf("l1: copy %s during migration: %w", table.name, err)
		}
		if _, err := tx.ExecContext(ctx, `DROP TABLE `+table.name+`;
			ALTER TABLE `+migration+` RENAME TO `+table.name+`;
			`+table.index); err != nil {
			return fmt.Errorf("l1: publish widened %s schema: %w", table.name, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("l1: commit Storage operation failure migration: %w", err)
	}
	if _, err := connection.ExecContext(ctx, "PRAGMA foreign_keys=ON"); err != nil {
		return fmt.Errorf("l1: restore foreign keys after Storage operation failure migration: %w", err)
	}
	rows, err := connection.QueryContext(ctx, "PRAGMA foreign_key_check")
	if err != nil {
		return fmt.Errorf("l1: verify Storage operation failure migration: %w", err)
	}
	defer rows.Close()
	if rows.Next() {
		return errors.New("l1: Storage operation failure migration violated a foreign key")
	}
	return rows.Err()
}

// migrateComputerAbortConstraints widens the branch-introduced abort table
// without assuming a fixed column set so a durable database from an earlier
// review build remains openable.
func (s *Store) migrateComputerAbortConstraints(ctx context.Context) error {
	connection, err := s.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("l1: acquire Computer abort migration connection: %w", err)
	}
	defer connection.Close()
	var sourceSQL string
	if err := connection.QueryRowContext(ctx, `SELECT sql FROM sqlite_master WHERE type='table' AND name='computer_reconfiguration_aborts'`).Scan(&sourceSQL); err != nil {
		return fmt.Errorf("l1: inspect Computer abort schema: %w", err)
	}
	if strings.Contains(sourceSQL, "'restoring'") && strings.Contains(sourceSQL, "'cloning'") {
		return nil
	}
	oldConstraint := ""
	for _, candidate := range []string{
		"'backing_up', 'resetting', 'exporting', 'importing', 'reimaging', 'growing'",
		"'backing_up', 'resetting', 'reimaging', 'growing'",
		"'backing_up', 'resetting', 'reimaging'",
	} {
		if strings.Contains(sourceSQL, candidate) {
			oldConstraint = candidate
			break
		}
	}
	const newConstraint = "'backing_up', 'resetting', 'restoring', 'cloning', 'exporting', 'importing', 'reimaging', 'growing'"
	if oldConstraint == "" {
		return errors.New("l1: Computer abort constraint has an unknown durable shape")
	}
	if _, err := connection.ExecContext(ctx, "PRAGMA foreign_keys=OFF"); err != nil {
		return fmt.Errorf("l1: disable foreign keys for Computer abort migration: %w", err)
	}
	defer connection.ExecContext(context.Background(), "PRAGMA foreign_keys=ON")
	tx, err := connection.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("l1: begin Computer abort schema migration: %w", err)
	}
	defer tx.Rollback()
	createSQL, err := migratedSQLiteCreateTable(sourceSQL, "computer_reconfiguration_aborts_migration",
		map[string]string{oldConstraint: newConstraint})
	if err != nil {
		return fmt.Errorf("l1: rewrite Computer abort schema: %w", err)
	}
	if _, err := tx.ExecContext(ctx, createSQL); err != nil {
		return fmt.Errorf("l1: create widened Computer abort schema: %w", err)
	}
	if err := copySQLiteTableColumns(ctx, tx, "computer_reconfiguration_aborts", "computer_reconfiguration_aborts_migration"); err != nil {
		return fmt.Errorf("l1: copy Computer aborts during migration: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DROP TABLE computer_reconfiguration_aborts`); err != nil {
		return fmt.Errorf("l1: replace old Computer abort schema: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `ALTER TABLE computer_reconfiguration_aborts_migration RENAME TO computer_reconfiguration_aborts`); err != nil {
		return fmt.Errorf("l1: publish widened Computer abort schema: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("l1: commit Computer abort schema migration: %w", err)
	}
	if _, err := connection.ExecContext(ctx, "PRAGMA foreign_keys=ON"); err != nil {
		return fmt.Errorf("l1: restore foreign keys after Computer abort migration: %w", err)
	}
	return nil
}

func (s *Store) Close() error {
	var settlementErr, checkpointErr, readErr error
	if s.settlementDB != nil {
		settlementErr = s.settlementDB.Close()
	}
	if s.checkpointDB != nil {
		checkpointErr = s.checkpointDB.Close()
	}
	if s.readDB != nil {
		readErr = s.readDB.Close()
	}
	return errors.Join(s.db.Close(), settlementErr, checkpointErr, readErr)
}

// CreateJob creates a job or returns the identical dispatch-key replay.
// JobOrigin records who a job is created for. A root submission carries only
// the authenticated client principal. A child submission additionally carries
// the parent facts L1 derived from the presented attempt credential; they are
// never read from the request body, so parentage cannot be forged.
type JobOrigin struct {
	OriginatingSubmitter string
	// SubmittedByRunLedger is L1's own classification of the authenticated
	// submitter against its configured trusted run-ledger identity. The server
	// decides it, because only the server holds that configuration and only it
	// knows what form the identity takes on the active fabric — a literal Node
	// ID on plain, a Tailscale StableID on tsnet. It is never read from a
	// request body.
	SubmittedByRunLedger bool
	Parent               *AttemptCredentialScope
}

// CreateJob creates a root job with no recorded submitter. It is the shape
// used by callers that have no authenticated principal to attribute.
func (s *Store) CreateJob(ctx context.Context, spec contract.JobSpec) (Job, bool, error) {
	return s.CreateJobAs(ctx, spec, JobOrigin{})
}

func (s *Store) CreateJobAs(ctx context.Context, spec contract.JobSpec, origin JobOrigin) (job Job, replayed bool, err error) {
	// Preserve the v1 submission contract: L1 canonicalizes routing tags before
	// structural validation and persistence.
	spec.RoutingTags = NormalizeTags(spec.RoutingTags)
	if err := validateJobSpec(&spec); err != nil {
		return Job{}, false, err
	}
	originatingSubmitter := strings.TrimSpace(origin.OriginatingSubmitter)
	submittedByRunLedger := origin.SubmittedByRunLedger
	var parentJobID, parentAttemptID sql.NullString
	spawnDepth := 0
	if origin.Parent != nil {
		// The cap is checked against the parent's recorded depth, so it cannot
		// be evaded by replaying an old credential: depth is immutable.
		if origin.Parent.SpawnDepth+1 > MaxSpawnDepth {
			return Job{}, false, protocolErrorWithDetails(contract.ErrorSpawnDepthExceeded,
				map[string]any{"spawn_depth": origin.Parent.SpawnDepth, "max_spawn_depth": MaxSpawnDepth},
				"job %q is at spawn depth %d and may not spawn past the cap of %d",
				origin.Parent.JobID, origin.Parent.SpawnDepth, MaxSpawnDepth)
		}
		parentJobID = sql.NullString{String: origin.Parent.JobID, Valid: true}
		parentAttemptID = sql.NullString{String: origin.Parent.AttemptID, Valid: true}
		spawnDepth = origin.Parent.SpawnDepth + 1
		// A child never widens authority: it inherits the root submitter rather
		// than adopting whoever happens to hold the credential.
		originatingSubmitter = origin.Parent.OriginatingSubmitter
		// It does not inherit the classification, though. A job spawned through
		// an attempt credential is its own direct-L1 submission with no Run, so
		// it keeps the credential its spawn chain depends on.
		submittedByRunLedger = false
	}
	if isComputerSpec(spec) {
		return Job{}, false, protocolError(contract.ErrorComputerResourceRequired,
			"Computer trait Jobs must be created through the durable Computer resource")
	}
	requiredCapabilities := RequiredCapabilities(spec)
	specJSON, err := json.Marshal(spec)
	if err != nil {
		return Job{}, false, internalError(err, "encode job specification")
	}
	hash := sha256.Sum256(specJSON)
	requestHash := hex.EncodeToString(hash[:])

	write, err := s.beginWriteTransaction(ctx, nil)
	if err != nil {
		return Job{}, false, internalError(err, "begin job creation")
	}
	tx := write.tx
	defer write.rollback()
	ctx = write.ctx
	// Beginning an immediate transaction can wait behind another writer. Read
	// time after acquiring it so a lease that expired while waiting is refused.
	now := write.at

	// Authorization ran before this transaction opened. Re-prove the credential
	// against the snapshot the write will commit on, so an attempt that lost
	// authority in that window cannot still persist a child.
	if origin.Parent != nil {
		if err := revalidateAttemptCredential(ctx, tx, *origin.Parent, now.UnixNano()); err != nil {
			return Job{}, false, err
		}
	}

	job, storedHash, err := getJobByDispatchKey(ctx, tx, spec.DispatchKey, now)
	if err == nil {
		if !replayWithinScope(origin, job) || storedHash != requestHash {
			return Job{}, false, protocolError(contract.ErrorDispatchKeyConflict, "dispatch key %q was already used with a different job", spec.DispatchKey)
		}
		return job, true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Job{}, false, internalError(err, "read dispatch key")
	}
	tombstone, err := readServiceTombstoneByDispatchHash(ctx, tx, hashDispatchKey(spec.DispatchKey))
	if err == nil {
		// A tombstone retains no parentage, so an in-job caller can never be
		// shown one: unverifiable scope is refused, not assumed.
		if !replayWithinScope(origin, tombstone.job()) || tombstone.requestHash != requestHash {
			return Job{}, false, protocolError(contract.ErrorDispatchKeyConflict, "dispatch key %q was already used with a different job", spec.DispatchKey)
		}
		return tombstone.job(), true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Job{}, false, internalError(err, "read removed dispatch key")
	}
	if origin.Parent != nil {
		canceled, _, cancelErr := cancellationDeadline(ctx, tx, origin.Parent.JobID)
		if cancelErr != nil {
			return Job{}, false, cancelErr
		}
		if canceled {
			return Job{}, false, protocolError(contract.ErrorUnauthorized, "cancellation revoked child creation authority")
		}
	}
	if spec.InstanceKey != nil {
		if origin.Parent == nil && originatingSubmitter == "" {
			return Job{}, false, protocolError(contract.ErrorInvalidRequest, "instance_key requires an authenticated Fabric submitter")
		}
		if err := instanceKeyConflict(ctx, tx, spec, origin); err != nil {
			return Job{}, false, err
		}
	}
	// A run identity label is a claim to speak for that run: the node keys a
	// one-shot's retained handoff by it and attributes the attempt's results
	// to it. Only a submitter entitled to the run may make the claim (wefty
	// #583). Like the check below, it follows replay resolution, so an
	// identical replay of a job stored before L1 checked still returns it.
	if err := authorizeRunIdentity(ctx, tx, spec, submittedByRunLedger, origin.Parent, now); err != nil {
		return Job{}, false, err
	}
	// Explicit malformed OCI owners are refused after replay. Missing run
	// labels are valid: execution uses the server-assigned Job ID, leaving the
	// immutable submission and run-identity entitlement untouched.
	if err := contract.ValidateHandoffOwner(spec); err != nil {
		return Job{}, false, protocolErrorWithDetails(contract.ErrorRunIdentityRequired,
			map[string]any{"kind": spec.Kind, "class": spec.Class},
			"%v", err)
	}

	job = Job{
		JobID:                newID("job"),
		State:                contract.JobQueued,
		Spec:                 spec,
		ParentJobID:          parentJobID.String,
		ParentAttemptID:      parentAttemptID.String,
		OriginatingSubmitter: originatingSubmitter,
		SpawnDepth:           spawnDepth,
		CreatedAt:            now,
		UpdatedAt:            now,
	}
	_, err = tx.ExecContext(ctx, `
INSERT INTO jobs(job_id, dispatch_key, request_hash, spec_json, state,
                 parent_job_id, parent_attempt_id, originating_submitter, submitted_by_run_ledger, spawn_depth, created_ns, updated_ns,
                 instance_namespace, instance_key, instance_class)
VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, job.JobID, spec.DispatchKey, requestHash, specJSON, job.State,
		parentJobID, parentAttemptID, originatingSubmitter, submittedByRunLedger, spawnDepth, now.UnixNano(), now.UnixNano(),
		instanceNamespace(origin), spec.InstanceKey, instanceClass(spec))
	if err != nil {
		// A concurrent identical submit can win the unique dispatch key. Read
		// it after rolling this transaction back and preserve replay semantics.
		_ = write.rollback()
		return s.readConcurrentSubmit(ctx, spec, requestHash, origin, err)
	}
	if err := admitSeatRun(ctx, tx, now, job, submittedByRunLedger); err != nil {
		return Job{}, false, err
	}
	for _, capability := range requiredCapabilities {
		if _, err := tx.ExecContext(ctx, "INSERT INTO job_required_capabilities(job_id, capability) VALUES(?, ?)", job.JobID, capability); err != nil {
			return Job{}, false, internalError(err, "store required job capability")
		}
	}
	if spec.Class == contract.JobClassService {
		if _, err := tx.ExecContext(ctx, `INSERT INTO service_jobs(job_id, desired_state, published_port)
			VALUES(?, ?, ?)`, job.JobID, contract.ServiceDesiredRunning, spec.PublishedPort); err != nil {
			return Job{}, false, internalError(err, "initialize service job")
		}
		job.ServiceJob = &ServiceJob{
			DesiredState:  contract.ServiceDesiredRunning,
			PublishedPort: spec.PublishedPort,
		}
		if spec.PublishedPort != nil {
			ready := false
			job.Ready = &ready
		}
	}
	for _, tag := range spec.RoutingTags {
		if _, err := tx.ExecContext(ctx, "INSERT INTO job_tags(job_id, tag) VALUES(?, ?)", job.JobID, tag); err != nil {
			return Job{}, false, internalError(err, "store job routing tags")
		}
	}
	if err := write.commit(); err != nil {
		return Job{}, false, internalError(err, "commit job creation")
	}
	return job, false, nil
}

// authorizeRunIdentity refuses a new job whose run identity labels name a run
// its submitter is not entitled to. The trusted run ledger dispatches every
// run, so it may name any. A child submitted through an attempt credential
// speaks for its parent's run and no other: its run_id must be the parent's
// run_id, and its handoff_owner_run_id the parent's run_id or the run whose
// handoff the parent itself reuses -- never more than the parent already
// holds. The parent is the credential's job, which L1 proved against the
// live attempt; its labels were checked the same way when it was stored, so
// the entitlement is inherited down the spawn chain and never widened. Any
// other submitter may name no run at all.
func authorizeRunIdentity(ctx context.Context, q queryer, spec contract.JobSpec, submittedByRunLedger bool,
	parent *AttemptCredentialScope, now time.Time) error {
	named := contract.RunIdentityLabels(spec)
	// A child is never classified as the ledger's own submission, whoever its
	// root was, so it always takes the parent branch below.
	if len(named) == 0 || submittedByRunLedger {
		return nil
	}
	labels := make([]string, 0, len(named))
	for _, label := range []string{contract.LabelRunID, contract.LabelHandoffOwnerRunID} {
		if _, found := named[label]; found {
			labels = append(labels, label)
		}
	}
	if parent == nil {
		return protocolErrorWithDetails(contract.ErrorRunIdentityNotEntitled,
			map[string]any{"labels": labels},
			"only the run ledger may name a run in %s: omit the run labels for a direct job, or submit an L3 run whose dispatch names it",
			strings.Join(labels, " or "))
	}
	parentJob, err := getJobByID(ctx, q, parent.JobID, now)
	if err != nil {
		return internalError(err, "read the credential's parent job")
	}
	parentRun := strings.TrimSpace(parentJob.Spec.Labels[contract.LabelRunID])
	entitled := map[string][]string{
		contract.LabelRunID:             {parentRun},
		contract.LabelHandoffOwnerRunID: {parentRun, contract.HandoffOwnerKey(parentJob.Spec)},
	}
	for _, label := range labels {
		if !slices.Contains(entitled[label], named[label]) {
			return protocolErrorWithDetails(contract.ErrorRunIdentityNotEntitled,
				map[string]any{"labels": labels, "parent_job_id": parent.JobID},
				"a child job may name only its parent job's own run in %s", label)
		}
	}
	return nil
}

// replayWithinScope decides whether a dispatch-key replay may be handed to
// this caller. A client principal keeps the historical behaviour. An attempt
// credential may replay only a key its own job already used, which is what
// keeps a retried attempt's resubmission idempotent; every other key is
// reported as a dispatch-key conflict, identical to the mismatched-request
// answer. Replay is therefore neither a way to read a job outside the
// credential's scope nor an oracle for which keys exist. The originating
// submitter must match as well: parentage alone is not identity, and a child
// always inherits its root submitter, so a divergence means the row is not the
// one this credential is entitled to.
func replayWithinScope(origin JobOrigin, replayed Job) bool {
	if origin.Parent == nil {
		return true
	}
	return replayed.ParentJobID != "" && replayed.ParentJobID == origin.Parent.JobID &&
		replayed.OriginatingSubmitter == origin.Parent.OriginatingSubmitter
}

func (s *Store) readConcurrentSubmit(ctx context.Context, spec contract.JobSpec, requestHash string, origin JobOrigin, insertErr error) (Job, bool, error) {
	var job Job
	var replayed bool
	err := s.withReadSnapshot(ctx, nil, func(ctx context.Context, reads readModel) error {
		var err error
		job, replayed, err = reads.concurrentSubmit(ctx, spec, requestHash, origin, insertErr)
		return err
	})
	return job, replayed, err
}

func (r *databaseReads) concurrentSubmit(ctx context.Context, spec contract.JobSpec, requestHash string, origin JobOrigin, insertErr error) (Job, bool, error) {
	dispatchKey := spec.DispatchKey
	job, storedHash, err := getJobByDispatchKey(ctx, r.q, dispatchKey, r.now())
	if err != nil {
		tombstone, tombstoneErr := readServiceTombstoneByDispatchHash(ctx, r.q, hashDispatchKey(dispatchKey))
		if tombstoneErr != nil {
			if errors.Is(err, sql.ErrNoRows) && errors.Is(tombstoneErr, sql.ErrNoRows) {
				if conflict := instanceKeyConflict(ctx, r.q, spec, origin); conflict != nil {
					return Job{}, false, conflict
				}
			}
			return Job{}, false, internalError(insertErr, "store job")
		}
		if !replayWithinScope(origin, tombstone.job()) || tombstone.requestHash != requestHash {
			return Job{}, false, protocolError(contract.ErrorDispatchKeyConflict, "dispatch key %q was already used with a different job", dispatchKey)
		}
		return tombstone.job(), true, nil
	}
	if !replayWithinScope(origin, job) || storedHash != requestHash {
		return Job{}, false, protocolError(contract.ErrorDispatchKeyConflict, "dispatch key %q was already used with a different job", dispatchKey)
	}
	return job, true, nil
}

func (s *Store) GetJob(ctx context.Context, jobID string) (job Job, err error) {
	err = s.withReadSnapshot(ctx, nil, func(ctx context.Context, reads readModel) error {
		job, err = readJob(ctx, reads, jobID)
		return err
	})
	return
}

// LookupRunLedgerJob returns the root one-shot job L1 accepted from its
// configured run ledger under dispatchKey. It is a read only recovery seam:
// it never creates, replays, or changes a job, and every out-of-scope key is
// reported with the same absence.
func (s *Store) LookupRunLedgerJob(ctx context.Context, dispatchKey string) (job Job, err error) {
	err = s.withReadSnapshot(ctx, nil, func(ctx context.Context, reads readModel) error {
		job, err = reads.ledgerJob(ctx, dispatchKey)
		if err != nil {
			return err
		}
		job, err = projectJobWithReads(ctx, reads, job, projectJobAll)
		return err
	})
	return
}

func (r *databaseReads) ledgerJob(ctx context.Context, dispatchKey string) (Job, error) {
	var jobID string
	err := r.q.QueryRowContext(ctx, `SELECT job_id FROM jobs
		WHERE dispatch_key=? AND COALESCE(parent_job_id, '')='' AND submitted_by_run_ledger=1`, dispatchKey).Scan(&jobID)
	if errors.Is(err, sql.ErrNoRows) {
		return Job{}, protocolError(contract.ErrorNotFound, "run-ledger dispatch was not found")
	}
	if err != nil {
		return Job{}, internalError(err, "look up run-ledger dispatch")
	}
	observeRead(ctx, "ledger_key")
	job, err := getJobByID(ctx, r.q, jobID, r.now())
	if err != nil {
		return Job{}, internalError(err, "read run-ledger dispatch")
	}
	if job.Spec.Class != contract.JobClassOneShot {
		return Job{}, protocolError(contract.ErrorNotFound, "run-ledger dispatch was not found")
	}
	return job, nil
}

// ListJobAttempts returns the retained execution summaries in chronological
// order. Service retention may prune old empty summaries; a one-shot keeps its
// sole attempt. Authority-bearing columns never cross this operator boundary.
func (s *Store) ListJobAttempts(ctx context.Context, jobID string) (attempts []Attempt, err error) {
	err = s.withReadSnapshot(ctx, nil, func(ctx context.Context, reads readModel) error {
		attempts, err = reads.attempts(ctx, jobID)
		return err
	})
	return
}

func listJobAttempts(ctx context.Context, q queryer, jobID string, now time.Time) ([]Attempt, error) {
	rows, err := q.QueryContext(ctx, `SELECT attempt_id, node_id, state, lease_expires_ns,
		result_json, late_result_json, image_observation_json, created_ns, updated_ns, COALESCE(interruption_reason, ''), started_ns, lease_boot_id, lease_deadline_ns
		FROM attempts WHERE job_id=? ORDER BY created_ns, attempt_id`, jobID)
	if err != nil {
		return nil, internalError(err, "list job attempts")
	}
	defer rows.Close()
	attempts := []Attempt{}
	for rows.Next() {
		var attempt Attempt
		var resultJSON, lateResultJSON, imageJSON []byte
		var leaseExpiresNS, createdNS, updatedNS int64
		var startedNS sql.NullInt64
		var authority attemptAuthority
		if err := rows.Scan(&attempt.AttemptID, &attempt.NodeID, &attempt.State, &leaseExpiresNS,
			&resultJSON, &lateResultJSON, &imageJSON, &createdNS, &updatedNS, &attempt.InterruptionReason, &startedNS, &authority.leaseBootID, &authority.leaseDeadlineNS); err != nil {
			return nil, internalError(err, "scan job attempt")
		}
		attempt.LeaseExpiresAt = time.Unix(0, leaseExpiresNS).UTC()
		authority.state, authority.leaseExpires = attempt.State, attempt.LeaseExpiresAt
		attempt.LeaseLive, err = attemptLeaseLive(ctx, now, authority)
		if err != nil {
			if errors.Is(err, errAttemptClockMissing) {
				return nil, err
			}
			// Sampling failure cannot grant lease authority or hide retained
			// Job evidence. Report the lease as not live and keep the read available.
			attempt.LeaseLive = false
		}
		attempt.CreatedAt = time.Unix(0, createdNS).UTC()
		attempt.UpdatedAt = time.Unix(0, updatedNS).UTC()
		if startedNS.Valid {
			started := time.Unix(0, startedNS.Int64).UTC()
			attempt.StartedAt = &started
		}
		if len(resultJSON) > 0 {
			attempt.Result = &ProcessResult{}
			if err := json.Unmarshal(resultJSON, attempt.Result); err != nil {
				return nil, internalError(err, "decode job attempt result")
			}
		}
		if len(lateResultJSON) > 0 {
			attempt.LateResult = &LateResultEvidence{}
			if err := json.Unmarshal(lateResultJSON, attempt.LateResult); err != nil {
				return nil, internalError(err, "decode job attempt late result")
			}
		}
		if len(imageJSON) > 0 {
			attempt.Image = &OCIImageEvidence{}
			if err := json.Unmarshal(imageJSON, attempt.Image); err != nil {
				return nil, internalError(err, "decode job attempt image evidence")
			}
		}
		attempts = append(attempts, attempt)
	}
	if err := rows.Err(); err != nil {
		return nil, internalError(err, "iterate job attempts")
	}
	observeRead(ctx, "attempts")
	return attempts, nil
}

// ListNodes returns the operator-visible fleet in stable node ID order.
func (s *Store) ListNodes(ctx context.Context) ([]Node, error) {
	var nodes []Node
	err := s.withReadSnapshot(ctx, nil, func(ctx context.Context, reads readModel) error {
		var err error
		nodes, err = reads.nodes(ctx)
		if err == nil {
			for i := range nodes {
				nodes[i] = s.nodeLiveness().project(nodes[i], leaseExpiryWallTime(ctx, reads.now()))
			}
		}
		return err
	})
	return nodes, err
}

func (r *databaseReads) nodes(ctx context.Context) ([]Node, error) {
	rows, err := r.q.QueryContext(ctx, "SELECT node_id FROM nodes ORDER BY node_id")
	if err != nil {
		return nil, internalError(err, "list node IDs")
	}
	defer rows.Close()

	var nodeIDs []string
	for rows.Next() {
		var nodeID string
		if err := rows.Scan(&nodeID); err != nil {
			return nil, internalError(err, "scan node ID")
		}
		nodeIDs = append(nodeIDs, nodeID)
	}
	if err := rows.Err(); err != nil {
		return nil, internalError(err, "iterate node IDs")
	}

	nodes := make([]Node, 0, len(nodeIDs))
	for _, nodeID := range nodeIDs {
		node, err := r.node(ctx, nodeID)
		if err != nil {
			return nil, internalError(err, "read listed node")
		}
		nodes = append(nodes, node)
	}
	return nodes, nil
}

// RegisterNode records a boot session and replaces its eligibility policy with
// the canonical operator-configured policy supplied by the server.
func (s *Store) RegisterNode(ctx context.Context, identity fabric.Identity, registration contract.NodeRegistration, policy NodePolicy, operatorExpected bool) (Node, error) {
	return s.registerNode(ctx, identity, registration, policy, operatorExpected, nodeRegistrationAdmission{})
}

type nodeRegistrationAdmission struct {
	automatic                 bool
	refreshUnconfiguredPolicy bool
}

// automatic is set only by the server after authenticated agent authorization.
// The absence check and initial intent are in the same write transaction.
func (s *Store) registerNode(ctx context.Context, identity fabric.Identity, registration contract.NodeRegistration, policy NodePolicy, operatorExpected bool, admission nodeRegistrationAdmission) (Node, error) {
	if registration.NodeID == "" || registration.BootSessionID == "" || registration.OS == "" || registration.Architecture == "" || registration.AgentVersion == "" {
		return Node{}, protocolError(contract.ErrorInvalidRequest, "node registration fields must be non-empty")
	}
	if identity.NodeID == "" {
		return Node{}, protocolError(contract.ErrorPrincipalForbidden, "authenticated Fabric identity has no node ID")
	}
	if policy.MaxOneshotSlots < 0 || policy.MaxServiceSlots < 0 {
		return Node{}, protocolError(contract.ErrorInvalidRequest, "configured node slot limits must be non-negative")
	}
	for capability := range registration.Capabilities {
		switch strings.ToLower(strings.TrimSpace(capability)) {
		case "max_oneshot_slots", "max_service_slots":
			return Node{}, protocolError(contract.ErrorInvalidRequest, "node capacity is control-plane policy, not an agent capability")
		}
	}
	tags := NormalizeTags(policy.Tags)
	for _, tag := range tags {
		if !validTag(tag) {
			return Node{}, protocolError(contract.ErrorInvalidRequest, "configured node tag %q is invalid", tag)
		}
	}
	now := canonicalTime(s.clock.Now())
	legacyObservation := registration.CapabilityRevision == 0
	if legacyObservation {
		observation := legacyCapabilityObservation(registration.Capabilities, now)
		registration.Capabilities = observation.Capabilities
		registration.CapabilityRevision = observation.Revision
		registration.CapabilityObservedAt = observation.ObservedAt
		registration.MissingCapabilities = observation.MissingCapabilities
	}
	incoming, err := canonicalCapabilityObservation(registrationCapabilityObservation(registration))
	if err != nil {
		return Node{}, err
	}
	registration.Capabilities = incoming.observation.Capabilities
	registration.CapabilityRevision = incoming.observation.Revision
	registration.CapabilityObservedAt = incoming.observation.ObservedAt
	registration.MissingCapabilities = incoming.observation.MissingCapabilities
	registration.CapabilityReasonCode = incoming.observation.ReasonCode
	if registration.SupersedeCapabilityRevision &&
		(incoming.observation.Capabilities["kind:oci"] ||
			!slices.Contains(incoming.observation.MissingCapabilities, "kind:oci") ||
			!incoming.observation.ReasonCode.ValidOCIRestriction()) {
		return Node{}, protocolError(contract.ErrorInvalidRequest, "capability supersede requires a restrictive OCI observation")
	}
	write, err := s.beginWriteTransaction(ctx, nil, now)
	if err != nil {
		return Node{}, internalError(err, "begin node registration")
	}
	tx := write.tx
	defer write.rollback()
	if err := guardGenerationRegistration(ctx, tx, registration); err != nil {
		return Node{}, err
	}
	var storedIdentity, storedBoot string
	var storedState contract.NodeState
	var storedCapabilitiesJSON, storedMissingJSON []byte
	var storedRevision, storedObservedNS int64
	var storedReason contract.CapabilityReasonCode
	var storedAutomaticallyAdmitted bool
	readErr := tx.QueryRowContext(ctx, `SELECT identity_node_id, boot_session_id, state, capabilities_json,
		capability_revision, capability_observed_ns, missing_capabilities_json, capability_reason_code, automatically_admitted
		FROM nodes WHERE node_id=?`, registration.NodeID).Scan(
		&storedIdentity, &storedBoot, &storedState, &storedCapabilitiesJSON, &storedRevision, &storedObservedNS, &storedMissingJSON, &storedReason,
		&storedAutomaticallyAdmitted,
	)
	// Refresh unconfigured policy from durable provenance, not old policy or
	// the setting that gates new admissions. Claim intent is never refreshed.
	if admission.refreshUnconfiguredPolicy && readErr == nil {
		policy = defaultNodePolicyForAdmission(registration.NodeID, storedAutomaticallyAdmitted)
		tags = NormalizeTags(policy.Tags)
	}
	replaceCapabilities := true
	advanceCapabilityObservedAt := false
	switch {
	case errors.Is(readErr, sql.ErrNoRows):
		if admission.automatic {
			// One enrolled identity approves at most its first Node binding.
			// Check under the same write lock as INSERT so a different stable
			// ID cannot bypass owner intent or race another first registration.
			var binding int
			bindingErr := tx.QueryRowContext(ctx, "SELECT 1 FROM nodes WHERE identity_node_id=? LIMIT 1", identity.NodeID).Scan(&binding)
			switch {
			case bindingErr == nil:
				admission.automatic = false
				policy = DefaultNodePolicy()
				tags = NormalizeTags(policy.Tags)
			case errors.Is(bindingErr, sql.ErrNoRows):
			default:
				return Node{}, internalError(bindingErr, "read existing Fabric identity binding")
			}
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO nodes(
			node_id, identity_node_id, boot_session_id, connect_host, root_instance_id, os, architecture, agent_version,
			capabilities_json, capability_revision, capability_observed_ns, missing_capabilities_json, capability_reason_code,
			state, last_heartbeat_ns, max_oneshot_slots, max_service_slots, authority_generation, claims_enabled, automatically_admitted
		) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?)`,
			registration.NodeID, identity.NodeID, registration.BootSessionID, registration.ConnectHost, registration.RootInstanceID,
			registration.OS, registration.Architecture, registration.AgentVersion,
			incoming.capabilitiesJSON, incoming.observation.Revision, incoming.observation.ObservedAt.UnixNano(), incoming.missingJSON, incoming.observation.ReasonCode,
			contract.NodeAlive, now.UnixNano(), policy.MaxOneshotSlots, policy.MaxServiceSlots, operatorExpected || admission.automatic, admission.automatic)
	case readErr != nil:
		return Node{}, internalError(readErr, "read existing node registration")
	case storedIdentity != identity.NodeID:
		return Node{}, protocolError(contract.ErrorIdentityBound, "stable node %q is bound to another Fabric identity", registration.NodeID)
	default:
		// A drain belongs to the boot session that asked for it. The same boot
		// session re-registering (a rejoin while its drain is still joining
		// resident attempts) must not silently undo that drain; only a new boot
		// session returns a draining node to alive.
		registeredState := contract.NodeAlive
		if storedBoot == registration.BootSessionID && storedState == contract.NodeDraining {
			registeredState = contract.NodeDraining
		}
		if storedBoot == registration.BootSessionID {
			if registration.SupersedeCapabilityRevision {
				incoming.observation.Revision = storedRevision + 1
				incoming, err = canonicalCapabilityObservation(incoming.observation)
				if err != nil {
					return Node{}, err
				}
				replaceCapabilities = true
			} else if legacyObservation {
				replaceCapabilities = false
			} else {
				decision, decisionErr := decideCapabilityObservation(incoming, storedCapabilitiesJSON, storedRevision, storedMissingJSON, storedReason)
				if decisionErr != nil {
					return Node{}, decisionErr
				}
				replaceCapabilities = decision == capabilityObservationReplace
				advanceCapabilityObservedAt = decision == capabilityObservationReplay && incoming.observation.ObservedAt.UnixNano() > storedObservedNS
			}
		}
		if replaceCapabilities {
			_, err = tx.ExecContext(ctx, `UPDATE nodes SET boot_session_id=?, connect_host=?, root_instance_id=?, os=?, architecture=?, agent_version=?,
				capabilities_json=?, capability_revision=?, capability_observed_ns=?, missing_capabilities_json=?, capability_reason_code=?,
				state=?, last_heartbeat_ns=?, max_oneshot_slots=?, max_service_slots=?, authority_generation=authority_generation+1
				WHERE node_id=?`, registration.BootSessionID, registration.ConnectHost, registration.RootInstanceID, registration.OS,
				registration.Architecture, registration.AgentVersion, incoming.capabilitiesJSON, incoming.observation.Revision,
				incoming.observation.ObservedAt.UnixNano(), incoming.missingJSON, incoming.observation.ReasonCode, registeredState,
				now.UnixNano(), policy.MaxOneshotSlots, policy.MaxServiceSlots, registration.NodeID)
		} else if advanceCapabilityObservedAt {
			_, err = tx.ExecContext(ctx, `UPDATE nodes SET boot_session_id=?, connect_host=?, root_instance_id=?, os=?, architecture=?, agent_version=?,
				capability_observed_ns=?, state=?, last_heartbeat_ns=?, max_oneshot_slots=?, max_service_slots=?, authority_generation=authority_generation+1
				WHERE node_id=?`, registration.BootSessionID, registration.ConnectHost, registration.RootInstanceID, registration.OS,
				registration.Architecture, registration.AgentVersion, incoming.observation.ObservedAt.UnixNano(), registeredState,
				now.UnixNano(), policy.MaxOneshotSlots, policy.MaxServiceSlots, registration.NodeID)
		} else {
			_, err = tx.ExecContext(ctx, `UPDATE nodes SET boot_session_id=?, connect_host=?, root_instance_id=?, os=?, architecture=?, agent_version=?,
				state=?, last_heartbeat_ns=?, max_oneshot_slots=?, max_service_slots=?, authority_generation=authority_generation+1
				WHERE node_id=?`, registration.BootSessionID, registration.ConnectHost, registration.RootInstanceID, registration.OS,
				registration.Architecture, registration.AgentVersion, registeredState, now.UnixNano(), policy.MaxOneshotSlots,
				policy.MaxServiceSlots, registration.NodeID)
		}
	}
	if err != nil {
		return Node{}, internalError(err, "store node registration")
	}
	if storedBoot != "" && storedBoot != registration.BootSessionID {
		if err := refuseLostSeatDialogs(ctx, tx, registration.NodeID, registration.BootSessionID, now); err != nil {
			return Node{}, err
		}
	}
	if err := replaceNodeTags(ctx, tx, registration.NodeID, tags); err != nil {
		return Node{}, internalError(err, "replace node tags")
	}
	code, scope := "node_registered", "node_session"
	details := map[string]any{"boot_session_id": registration.BootSessionID}
	if errors.Is(readErr, sql.ErrNoRows) {
		details["claims_enabled"] = operatorExpected || admission.automatic
	}
	notable := errors.Is(readErr, sql.ErrNoRows) || storedBoot != registration.BootSessionID
	if storedState != contract.NodeAlive && storedState != contract.NodeDraining && readErr == nil {
		code, scope = "node_alive", "node_liveness"
		details = nil
		notable = true
	}
	if replaceCapabilities {
		capabilityCode := string(incoming.observation.ReasonCode)
		changed := incoming.observation.ReasonCode != storedReason || !bytes.Equal(storedMissingJSON, incoming.missingJSON) || storedBoot != registration.BootSessionID
		if capabilityCode == "" && storedReason != "" {
			capabilityCode = "node_capability_recovered"
		}
		if capabilityCode != "" && changed {
			code, scope = capabilityCode, "node_capability"
			details = map[string]any{"missing_capabilities": incoming.observation.MissingCapabilities, "capability_revision": incoming.observation.Revision}
			notable = true
		}
	}
	if notable {
		if err := recordNodeCondition(ctx, tx, registration.NodeID, code, scope, now, details); err != nil {
			return Node{}, internalError(err, "record node registration condition")
		}
	}
	// Validate the effective stored observation; legacy same-boot registration
	// may have ignored the incoming capability set.
	var generationCapabilitiesJSON []byte
	if registration.AgentGenerationID != "" {
		if err := tx.QueryRowContext(ctx, `SELECT capabilities_json FROM nodes WHERE node_id=?`, registration.NodeID).Scan(&generationCapabilitiesJSON); err != nil {
			return Node{}, err
		}
		var capabilities map[string]bool
		if err := json.Unmarshal(generationCapabilitiesJSON, &capabilities); err != nil {
			return Node{}, err
		}
		if err := validateGenerationProtocolObservation(ctx, tx, registration.NodeID, capabilities); err != nil {
			return Node{}, err
		}
	}
	if err := recordPrimaryGeneration(ctx, tx, registration, now); err != nil {
		return Node{}, internalError(err, "record primary generation")
	}
	if err := refreshPrimaryGenerationObservation(ctx, tx, registration.NodeID, now); err != nil {
		return Node{}, err
	}
	if err := armIdleNodeSeatDeadlines(ctx, tx, registration.NodeID); err != nil {
		return Node{}, internalError(err, "arm idle host VM Seat deadlines")
	}
	node, err := getNode(ctx, tx, registration.NodeID)
	if err != nil {
		return Node{}, internalError(err, "read registered node")
	}
	if err := write.commit(); err != nil {
		return Node{}, internalError(err, "commit node registration")
	}
	return node, nil
}

func replaceNodeTags(ctx context.Context, tx *sql.Tx, nodeID string, tags []string) error {
	if _, err := tx.ExecContext(ctx, "DELETE FROM node_tags WHERE node_id=?", nodeID); err != nil {
		return err
	}
	for _, tag := range tags {
		if _, err := tx.ExecContext(ctx, "INSERT INTO node_tags(node_id, tag) VALUES(?, ?)", nodeID, tag); err != nil {
			return err
		}
	}
	return nil
}

// HeartbeatNode is retained for store tests that exercise liveness without the
// live agent protocol's required capability observation.
func (s *Store) HeartbeatNode(ctx context.Context, identityNodeID, nodeID, bootSessionID string) (Node, error) {
	return s.heartbeatNode(ctx, identityNodeID, nodeID, bootSessionID, nil, nil, false)
}

// HeartbeatNodeWithPolicy is retained for tests that refresh effective policy
// without going through the live agent protocol's required observation.
func (s *Store) HeartbeatNodeWithPolicy(ctx context.Context, identityNodeID, nodeID, bootSessionID string, policy NodePolicy) (Node, error) {
	return s.heartbeatNode(ctx, identityNodeID, nodeID, bootSessionID, nil, &policy, false)
}

// HeartbeatNodeWithCapabilityObservation atomically applies one complete
// capability observation with liveness and configured capacity refresh.
func (s *Store) HeartbeatNodeWithCapabilityObservation(ctx context.Context, identityNodeID, nodeID, bootSessionID string, observation contract.CapabilityObservation, policy NodePolicy) (Node, error) {
	return s.heartbeatNode(ctx, identityNodeID, nodeID, bootSessionID, &observation, &policy, false)
}

func (s *Store) heartbeatNode(ctx context.Context, identityNodeID, nodeID, bootSessionID string, observation *contract.CapabilityObservation, policy *NodePolicy, refreshUnconfiguredPolicy bool) (Node, error) {
	now := canonicalTime(s.clock.Now())
	if policy != nil && (policy.MaxOneshotSlots < 0 || policy.MaxServiceSlots < 0) {
		return Node{}, protocolError(contract.ErrorInvalidRequest, "configured node slot limits must be non-negative")
	}
	write, err := s.beginWriteTransaction(ctx, nil, now)
	if err != nil {
		return Node{}, internalError(err, "begin node heartbeat")
	}
	tx := write.tx
	defer write.rollback()
	var storedIdentity, storedBoot string
	var storedState contract.NodeState
	var storedCapabilitiesJSON, storedMissingJSON []byte
	var storedRevision, storedObservedNS int64
	var storedReason contract.CapabilityReasonCode
	var storedAutomaticallyAdmitted bool
	if err := tx.QueryRowContext(ctx, `SELECT identity_node_id, boot_session_id, state, capabilities_json,
		capability_revision, capability_observed_ns, missing_capabilities_json, capability_reason_code, automatically_admitted
		FROM nodes WHERE node_id=?`, nodeID).Scan(&storedIdentity, &storedBoot, &storedState, &storedCapabilitiesJSON,
		&storedRevision, &storedObservedNS, &storedMissingJSON, &storedReason, &storedAutomaticallyAdmitted); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Node{}, protocolError(contract.ErrorNodeNotRegistered, "node %q is not registered", nodeID)
		}
		return Node{}, internalError(err, "read heartbeating node session")
	}
	if storedIdentity != identityNodeID || storedBoot != bootSessionID ||
		(storedState != contract.NodeAlive && storedState != contract.NodeStale && storedState != contract.NodeDraining) {
		return Node{}, s.nodeSessionError(ctx, tx, nodeID, identityNodeID, bootSessionID, "heartbeat")
	}
	if refreshUnconfiguredPolicy {
		fallback := defaultNodePolicyForAdmission(nodeID, storedAutomaticallyAdmitted)
		policy = &fallback
	}
	var incoming storedCapabilityObservation
	replaceCapabilities := false
	advanceCapabilityObservedAt := false
	if observation != nil {
		incoming, err = canonicalCapabilityObservation(*observation)
		if err != nil {
			return Node{}, err
		}
		decision, decisionErr := decideCapabilityObservation(incoming, storedCapabilitiesJSON, storedRevision, storedMissingJSON, storedReason)
		if decisionErr != nil {
			return Node{}, decisionErr
		}
		replaceCapabilities = decision == capabilityObservationReplace
		advanceCapabilityObservedAt = decision == capabilityObservationReplay && incoming.observation.ObservedAt.UnixNano() > storedObservedNS
	}
	if replaceCapabilities {
		if err := validateGenerationProtocolObservation(ctx, tx, nodeID, incoming.observation.Capabilities); err != nil {
			return Node{}, err
		}
	}
	state := storedState
	if storedState == contract.NodeAlive || storedState == contract.NodeStale {
		state = contract.NodeAlive
	}
	if replaceCapabilities && policy != nil {
		_, err = tx.ExecContext(ctx, `UPDATE nodes SET state=?, last_heartbeat_ns=?, max_oneshot_slots=?, max_service_slots=?,
			capabilities_json=?, capability_revision=?, capability_observed_ns=?, missing_capabilities_json=?, capability_reason_code=? WHERE node_id=?`,
			state, now.UnixNano(), policy.MaxOneshotSlots, policy.MaxServiceSlots, incoming.capabilitiesJSON, incoming.observation.Revision,
			incoming.observation.ObservedAt.UnixNano(), incoming.missingJSON, incoming.observation.ReasonCode, nodeID)
	} else if replaceCapabilities {
		_, err = tx.ExecContext(ctx, `UPDATE nodes SET state=?, last_heartbeat_ns=?, capabilities_json=?, capability_revision=?,
			capability_observed_ns=?, missing_capabilities_json=?, capability_reason_code=? WHERE node_id=?`, state, now.UnixNano(),
			incoming.capabilitiesJSON, incoming.observation.Revision, incoming.observation.ObservedAt.UnixNano(), incoming.missingJSON,
			incoming.observation.ReasonCode, nodeID)
	} else if advanceCapabilityObservedAt && policy != nil {
		_, err = tx.ExecContext(ctx, `UPDATE nodes SET state=?, last_heartbeat_ns=?, max_oneshot_slots=?, max_service_slots=?,
			capability_observed_ns=? WHERE node_id=?`, state, now.UnixNano(), policy.MaxOneshotSlots, policy.MaxServiceSlots,
			incoming.observation.ObservedAt.UnixNano(), nodeID)
	} else if advanceCapabilityObservedAt {
		_, err = tx.ExecContext(ctx, `UPDATE nodes SET state=?, last_heartbeat_ns=?, capability_observed_ns=? WHERE node_id=?`,
			state, now.UnixNano(), incoming.observation.ObservedAt.UnixNano(), nodeID)
	} else if policy != nil {
		_, err = tx.ExecContext(ctx, `UPDATE nodes SET state=?, last_heartbeat_ns=?, max_oneshot_slots=?, max_service_slots=? WHERE node_id=?`,
			state, now.UnixNano(), policy.MaxOneshotSlots, policy.MaxServiceSlots, nodeID)
	} else {
		_, err = tx.ExecContext(ctx, `UPDATE nodes SET state=?, last_heartbeat_ns=? WHERE node_id=?`, state, now.UnixNano(), nodeID)
	}
	if err != nil {
		return Node{}, internalError(err, "update node heartbeat")
	}
	// Unmarked Nodes keep main's rule: tags refresh at registration, not at
	// heartbeat. Only a marked Node's policy is derived here.
	if refreshUnconfiguredPolicy && storedAutomaticallyAdmitted {
		if err := replaceNodeTags(ctx, tx, nodeID, NormalizeTags(policy.Tags)); err != nil {
			return Node{}, internalError(err, "refresh unconfigured node tags")
		}
	}
	if state != storedState {
		if err := recordNodeCondition(ctx, tx, nodeID, "node_"+string(state), "node_liveness", now, nil); err != nil {
			return Node{}, internalError(err, "record heartbeat liveness condition")
		}
	}
	if replaceCapabilities && (incoming.observation.ReasonCode != storedReason || !bytes.Equal(storedMissingJSON, incoming.missingJSON)) {
		code := string(incoming.observation.ReasonCode)
		if code == "" && storedReason != "" {
			code = "node_capability_recovered"
		}
		if code != "" {
			if err := recordNodeCondition(ctx, tx, nodeID, code, "node_capability", now, map[string]any{
				"missing_capabilities": incoming.observation.MissingCapabilities, "capability_revision": incoming.observation.Revision,
			}); err != nil {
				return Node{}, internalError(err, "record heartbeat capability condition")
			}
		}
	}
	if err := refreshPrimaryGenerationObservation(ctx, tx, nodeID, now); err != nil {
		return Node{}, err
	}
	if err := armIdleNodeSeatDeadlines(ctx, tx, nodeID); err != nil {
		return Node{}, internalError(err, "arm idle host VM Seat deadlines")
	}
	node, err := getNode(ctx, tx, nodeID)
	if err != nil {
		return Node{}, internalError(err, "read heartbeating node")
	}
	if err := write.commit(); err != nil {
		return Node{}, internalError(err, "commit node heartbeat")
	}
	return node, nil
}

// ClaimJob atomically performs class-scoped eligibility selection, capacity
// admission, fencing, attempt creation, and lease establishment. Every
// eligibility predicate is part of the UPDATE that wins the queued row.
func (s *Store) ClaimJob(ctx context.Context, identityNodeID, nodeID, bootSessionID, class string, excludedJobIDs ...string) (*Claim, error) {
	return s.claimJob(ctx, identityNodeID, nodeID, bootSessionID, class, nil, excludedJobIDs...)
}

func (s *Store) claimJob(ctx context.Context, identityNodeID, nodeID, bootSessionID, class string, queued *bool, excludedJobIDs ...string) (*Claim, error) {
	if class != contract.JobClassOneShot && class != contract.JobClassService {
		return nil, protocolError(contract.ErrorInvalidRequest, "claim class must be %q or %q", contract.JobClassOneShot, contract.JobClassService)
	}
	exclusionClause, exclusionArguments, err := claimExclusion(excludedJobIDs)
	if err != nil {
		return nil, err
	}
	empty, waiting, err := s.emptyClaimPoll(ctx, identityNodeID, nodeID, bootSessionID, class, queued != nil, exclusionClause, exclusionArguments)
	if err != nil {
		return nil, err
	}
	if empty {
		if queued != nil {
			*queued = waiting
		}
		return nil, nil
	}
	write, err := s.beginWriteTransaction(ctx, nil)
	if err != nil {
		return nil, internalError(err, "begin job claim")
	}
	tx := write.tx
	defer write.rollback()
	ctx = write.ctx
	if err := attemptClockError(ctx); err != nil {
		return nil, internalError(err, "claim Attempt lease clock")
	}

	var nodeState contract.NodeState
	var storedIdentity, storedBoot string
	var heartbeatNS int64
	var authorityGeneration int64
	var claimsEnabled bool
	err = tx.QueryRowContext(ctx, "SELECT identity_node_id, boot_session_id, state, last_heartbeat_ns+heartbeat_sleep_ns, authority_generation, claims_enabled FROM nodes WHERE node_id=?", nodeID).
		Scan(&storedIdentity, &storedBoot, &nodeState, &heartbeatNS, &authorityGeneration, &claimsEnabled)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, protocolError(contract.ErrorNodeNotRegistered, "node %q is not registered", nodeID)
	}
	if err != nil {
		return nil, internalError(err, "read claiming node")
	}
	if storedIdentity != identityNodeID {
		return nil, protocolError(contract.ErrorIdentityBound, "stable node %q is bound to another Fabric identity", nodeID)
	}
	if storedBoot != bootSessionID {
		return nil, protocolError(contract.ErrorNodeSessionReplaced, "node %q boot session has been replaced", nodeID)
	}
	now := write.at
	nodeState, err = s.reconcileClaimingNode(ctx, tx, nodeID, nodeState, time.Unix(0, heartbeatNS).UTC(), now)
	if err != nil {
		return nil, err
	}
	if nodeState != contract.NodeAlive {
		if err := write.commit(); err != nil {
			return nil, internalError(err, "commit node liveness transition")
		}
		switch nodeState {
		case contract.NodeDead:
			return nil, protocolError(contract.ErrorNodeDead, "node %q is dead", nodeID)
		case contract.NodeDraining:
			return nil, protocolError(contract.ErrorNodeDraining, "node %q is draining", nodeID)
		default:
			return nil, protocolError(contract.ErrorConflict, "node %q is not alive", nodeID)
		}
	}
	// Operator claim intent is not liveness: a claims-disabled node is
	// eligible for nothing, which is the ordinary empty claim. Answering with
	// node_draining here would tell the agent its boot session is draining,
	// and the agent would cancel the very attempts the operator asked it to
	// finish. Only the node's real draining state above earns that code.
	if !claimsEnabled {
		return nil, nil
	}
	if queued != nil {
		*queued, err = queuedOCIWork(ctx, tx, nodeID)
		if err != nil {
			return nil, internalError(err, "read queued OCI demand")
		}
	}
	if class == contract.JobClassOneShot {
		if _, err := tx.ExecContext(ctx, `UPDATE jobs
			SET state=?, current_attempt_id=NULL, prestart_next_retry_at_ns=NULL,
				prestart_terminal_reason=?, updated_ns=?
			WHERE `+expiredPrestartJobs,
			contract.JobFailed, "pre-start infrastructure budget expired while awaiting scheduling",
			now.UnixNano(), contract.JobQueued, now.UnixNano()); err != nil {
			return nil, internalError(err, "terminalize expired pre-start scheduling gap")
		}
	}

	leaseExpires := canonicalTime(now.Add(s.leaseDuration))
	leaseBoot, leaseDeadline := attemptLeaseDeadline(ctx, now, leaseExpires)
	attemptID := newID("attempt")
	var jobID string
	var specJSON []byte
	var fence int64
	var createdNS int64
	var imageResolutionJSON []byte
	var prestartDeadlineNS sql.NullInt64
	var claimedParentJobID, claimedParentAttemptID sql.NullString
	var originatingSubmitter string
	var submittedByRunLedger bool
	var spawnDepth int
	// SQLite's immediate writer transaction serializes this count-then-insert.
	// A Postgres adapter must instead lock the node row or retry serializable
	// transactions so concurrent claims cannot over-admit either class.
	claimQuery := `
UPDATE jobs
SET state=@job_claimed, current_attempt_id=@attempt_id, completion_replay_attempt_id=NULL,
    fence_counter=fence_counter+1, updated_ns=@now_ns,
    restart_count=restart_count+CASE WHEN next_restart_at_ns IS NOT NULL THEN 1 ELSE 0 END,
    next_restart_at_ns=NULL
WHERE job_id=(
` + claimCandidateQuery + `)
AND state=@job_queued
	RETURNING job_id, spec_json, fence_counter, created_ns,
	          image_resolution_json, prestart_budget_deadline_ns,
	          parent_job_id, parent_attempt_id, originating_submitter, submitted_by_run_ledger, spawn_depth`
	claimArguments := append(claimCandidateArguments(nodeID, bootSessionID, class, now, authorityGeneration, exclusionArguments),
		sql.Named("attempt_id", attemptID))
	err = tx.QueryRowContext(ctx, fmt.Sprintf(claimQuery, exclusionClause), claimArguments...).
		Scan(&jobID, &specJSON, &fence, &createdNS, &imageResolutionJSON, &prestartDeadlineNS,
			&claimedParentJobID, &claimedParentAttemptID, &originatingSubmitter, &submittedByRunLedger, &spawnDepth)
	if errors.Is(err, sql.ErrNoRows) {
		if err := write.commit(); err != nil {
			return nil, internalError(err, "commit empty claim")
		}
		return nil, nil
	}
	if err != nil {
		return nil, internalError(err, "atomically claim job")
	}
	var spec contract.JobSpec
	if err := json.Unmarshal(specJSON, &spec); err != nil {
		return nil, internalError(err, "decode claimed job")
	}
	if spec.Kind == contract.JobKindOCI && spec.Class == contract.JobClassOneShot {
		if !prestartDeadlineNS.Valid {
			prestartDeadlineNS = sql.NullInt64{Int64: now.Add(s.prestartInfrastructureBudget).UnixNano(), Valid: true}
		}
		if _, err := tx.ExecContext(ctx, `UPDATE jobs
			SET prestart_budget_deadline_ns=COALESCE(prestart_budget_deadline_ns, ?), prestart_next_retry_at_ns=NULL
			WHERE job_id=?`, prestartDeadlineNS.Int64, jobID); err != nil {
			return nil, internalError(err, "initialize pre-start infrastructure budget")
		}
	}
	if len(imageResolutionJSON) > 0 {
		var resolution jobImageResolution
		if err := json.Unmarshal(imageResolutionJSON, &resolution); err != nil {
			return nil, internalError(err, "decode claimed job image resolution")
		}
		if spec.Kind != contract.JobKindOCI || spec.Execution.OCI == nil {
			return nil, internalError(errors.New("non-OCI job has image resolution"), "decode claimed job image resolution")
		}
		execution := *spec.Execution.OCI
		execution.Image = spec.Execution.OCI.Image
		execution.Image.Digest = &resolution.TopLevelDigest
		spec.Execution.OCI = &execution
	}
	fencingToken := strconv.FormatInt(fence, 10)
	attemptCreatedNS := now.UnixNano()
	if spec.Restartable {
		var latest sql.NullInt64
		if err := tx.QueryRowContext(ctx, "SELECT MAX(created_ns) FROM attempts WHERE job_id=?", jobID).Scan(&latest); err != nil {
			return nil, internalError(err, "read predecessor Attempt timestamp")
		}
		if latest.Valid && latest.Int64 >= attemptCreatedNS {
			attemptCreatedNS = latest.Int64 + 1
		}
	}
	var latestRestartNS sql.NullInt64
	if err := tx.QueryRowContext(ctx, "SELECT MAX(created_ns) FROM service_restart_requests WHERE job_id=?", jobID).Scan(&latestRestartNS); err != nil {
		return nil, internalError(err, "read latest service restart request")
	}
	// A restart request applies only to the attempt that existed when it was
	// accepted. SQLite and injected clocks may return the same nanosecond for
	// consecutive transactions, so make the fresh attempt strictly newer than
	// every already-consumed request instead of relying on wall-clock progress.
	if latestRestartNS.Valid && latestRestartNS.Int64 >= attemptCreatedNS {
		attemptCreatedNS = latestRestartNS.Int64 + 1
	}
	_, err = tx.ExecContext(ctx, `
	INSERT INTO attempts(attempt_id, job_id, node_id, boot_session_id, state, fencing_token, lease_expires_ns, lease_boot_id, lease_deadline_ns, authority_generation,
	                     image_observation_json, image_observation_hash, created_ns, updated_ns)
	VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, ?, ?)`, attemptID, jobID, nodeID, bootSessionID, contract.AttemptClaimed,
		fencingToken, leaseExpires.UnixNano(), leaseBoot, leaseDeadline, authorityGeneration, attemptCreatedNS, now.UnixNano())
	if err != nil {
		return nil, internalError(err, "create claimed attempt")
	}
	// Mint the attempt credential in the claim transaction: a claim either
	// yields a credential or does not happen. Every class and kind is minted
	// for uniformly; delivery into the workload is the agent's separate
	// concern. Only the digest is persisted.
	attemptToken, attemptTokenHash, err := newAttemptCredential()
	if err != nil {
		return nil, internalError(err, "mint attempt credential")
	}
	if err := insertAttemptCredential(ctx, tx, attemptTokenHash, AttemptCredentialScope{
		AttemptID: attemptID, JobID: jobID, NodeID: nodeID,
		OriginatingSubmitter: originatingSubmitter, SpawnDepth: spawnDepth,
	}, now.UnixNano()); err != nil {
		return nil, err
	}
	var computerStorage *ComputerStorageClaim
	if class == contract.JobClassService {
		bindingResult, err := tx.ExecContext(ctx, `UPDATE service_jobs
			SET bound_node_id=CASE WHEN bound_node_id IS NULL THEN ? ELSE bound_node_id END,
				next_restart_at=NULL, healthy_since_ns=NULL, published_attempt_id=NULL
			WHERE job_id=? AND (bound_node_id IS NULL OR bound_node_id=?)`, nodeID, jobID, nodeID)
		if err != nil {
			return nil, internalError(err, "begin service restart attempt")
		}
		if err := requireClaimBindingUpdate(bindingResult, "service Job", jobID, nodeID); err != nil {
			return nil, err
		}
		if computerID, mapped, mapErr := computerIDForJob(ctx, tx, jobID); mapErr != nil {
			return nil, mapErr
		} else if mapped {
			bindingResult, err := tx.ExecContext(ctx, `UPDATE computers
				SET bound_node_id=CASE WHEN bound_node_id IS NULL THEN ? ELSE bound_node_id END, updated_ns=?
				WHERE computer_id=? AND current_job_id=? AND placement_node_id=?
					AND (bound_node_id IS NULL OR bound_node_id=?)`,
				nodeID, now.UnixNano(), computerID, jobID, nodeID, nodeID)
			if err != nil {
				return nil, internalError(err, "bind Computer service projection")
			}
			if err := requireClaimBindingUpdate(bindingResult, "Computer", computerID, nodeID); err != nil {
				return nil, err
			}
			var storage ComputerStorageClaim
			storage.ComputerSettings = &ComputerSettings{}
			if err := tx.QueryRowContext(ctx, `SELECT c.computer_id, c.storage_id, c.storage_generation, c.intent_revision,
				c.submit_enabled, c.submit_intent_revision, c.submit_max_inflight, c.submit_policy_revision,
				c.desired_disk_bytes,
				p.chown, c.seat_limit, c.idle_action, c.network, p.image_seat_places, c.seat_request_made
				FROM computers c JOIN computer_job_projections p ON p.computer_id=c.computer_id AND p.job_id=c.current_job_id
				WHERE c.computer_id=? AND c.current_job_id=?`, computerID, jobID).
				Scan(&storage.ComputerID, &storage.StorageID, &storage.StorageGeneration, &storage.IntentRevision,
					&storage.SubmitEnabled, &storage.SubmitIntentRevision, &storage.SubmitMaxInflight,
					&storage.SubmitPolicyRevision, &storage.DiskBytes, &storage.Chown,
					&storage.SeatLimit, &storage.IdleAction, &storage.Network, &storage.ImageSeatPlaces, &storage.SeatRequestMade); err != nil {
				return nil, internalError(err, "read claimed Computer Storage identity")
			}
			// The node runs Seats from this claim, so it carries the effective
			// Seat places, including the default-image fallback (#1155).
			if !storage.SeatRequestMade {
				storage.ImageSeatPlaces = s.imageSeatPlaces(storage.ImageSeatPlaces, spec)
			}
			computerStorage = &storage
		}
	}
	if _, err := s.pruneServiceAttemptSummaries(ctx, tx, jobID, now); err != nil {
		return nil, err
	}
	if err := pruneAttemptCredentials(ctx, tx); err != nil {
		return nil, err
	}
	var restartJob Job
	if spec.Restartable {
		restartJob = Job{JobID: jobID, State: contract.JobClaimed, Spec: spec, CurrentAttemptID: attemptID}
		if err := populateOneshotRestart(ctx, tx, &restartJob); err != nil {
			return nil, err
		}
	}
	if err := write.commit(); err != nil {
		return nil, internalError(err, "commit job claim")
	}
	claim := &Claim{
		SubmittedByRunLedger: submittedByRunLedger,
		Job: Job{
			JobID: jobID, NodeID: nodeID, State: contract.JobClaimed, Spec: spec, CurrentAttemptID: attemptID,
			ParentJobID: claimedParentJobID.String, ParentAttemptID: claimedParentAttemptID.String,
			OriginatingSubmitter: originatingSubmitter, SpawnDepth: spawnDepth,
			CreatedAt: time.Unix(0, createdNS).UTC(), UpdatedAt: now,
		},
		Lease: AttemptLease{
			AttemptID: attemptID, FencingToken: fencingToken, LeaseExpires: leaseExpires,
			LeaseTTL: leaseExpires.Sub(now), SleepCreditBoot: leaseSleepCreditBoot(ctx),
		},
		AttemptToken:    attemptToken,
		ComputerStorage: computerStorage,
	}
	claim.Job.RestartRecovery = restartJob.RestartRecovery
	if prestartDeadlineNS.Valid {
		deadline := time.Unix(0, prestartDeadlineNS.Int64).UTC()
		claim.PrestartDeadline = &deadline
	}
	return claim, nil
}

func requireClaimBindingUpdate(result sql.Result, resource, resourceID, nodeID string) error {
	affected, err := result.RowsAffected()
	if err != nil {
		return internalError(err, "read claimed binding result")
	}
	if affected != 1 {
		return internalError(fmt.Errorf("%s %s binding or placement diverged from claiming node %s",
			resource, resourceID, nodeID), "bind claimed service")
	}
	return nil
}

// expiredPrestartJobs selects the queued one-shot jobs whose pre-start
// infrastructure budget has run out, with the arguments (queued state, now).
// A one-shot claim fails them before it looks for work.
const expiredPrestartJobs = `state=? AND prestart_budget_deadline_ns IS NOT NULL
				AND prestart_budget_deadline_ns<=?
				AND NOT EXISTS (SELECT 1 FROM service_jobs WHERE service_jobs.job_id=jobs.job_id)`

// claimCandidateQuery selects the one job a claim would win, with
// claimCandidateArguments and the exclusion clause in place of %s. The claim
// UPDATE and the read-only empty-poll check share it, so they cannot disagree
// about what is claimable.
const claimCandidateQuery = `  SELECT j.job_id
	  FROM jobs j
	  LEFT JOIN service_jobs candidate_service ON candidate_service.job_id=j.job_id
	  LEFT JOIN computer_job_projections candidate_projection ON candidate_projection.job_id=j.job_id
	  LEFT JOIN computers candidate_computer ON candidate_computer.computer_id=candidate_projection.computer_id
		  WHERE j.state=@job_queued AND j.outcome=''
		    AND (candidate_projection.job_id IS NULL OR (
		      candidate_projection.current=1
		      AND candidate_computer.current_job_id=j.job_id
		      AND candidate_computer.desired_state=@desired_running
		      AND candidate_computer.reconfiguration_phase='stable'
		      AND candidate_computer.placement_node_id=@node_id
		      -- A Computer may be claimed only while it names Storage that
		      -- was actually published. A generation retired by an
		      -- unsuccessful copy must never reach a helper, which would
		      -- format a fresh empty disk under that Computer identity.
		      AND EXISTS (
		        SELECT 1 FROM computer_storage_generations published_storage
		        WHERE published_storage.computer_id=candidate_computer.computer_id
		          AND published_storage.storage_generation=candidate_computer.storage_generation
		          AND published_storage.phase='current'
		      )
		    ))
	    AND (
	      (
	        @class='one-shot'
	        AND candidate_service.job_id IS NULL
	        AND (j.next_restart_at_ns IS NULL OR j.next_restart_at_ns<=@now_ns)
	        AND (j.prestart_next_retry_at_ns IS NULL OR j.prestart_next_retry_at_ns<=@now_ns)
	        AND (j.prestart_budget_deadline_ns IS NULL OR j.prestart_budget_deadline_ns>@now_ns)
	        AND (
	          SELECT COUNT(*)
	          FROM attempts active_oneshot
	          WHERE active_oneshot.node_id=@node_id
	            AND active_oneshot.state IN (@attempt_claimed, @attempt_running, @attempt_awaiting_input)
	            AND NOT EXISTS (
	              SELECT 1 FROM service_jobs active_service
	              WHERE active_service.job_id=active_oneshot.job_id
	            )
	        ) < (
	          SELECT max_oneshot_slots FROM nodes WHERE node_id=@node_id
	        )
	      )
	      OR
	      (
	        @class='service'
	        AND candidate_service.job_id IS NOT NULL
	        AND candidate_service.desired_state=@desired_running
	        AND (candidate_service.bound_node_id IS NULL OR candidate_service.bound_node_id=@node_id)
	        AND candidate_service.policy_stop_json IS NULL
	        AND (candidate_service.next_restart_at IS NULL OR candidate_service.next_restart_at<=@now_ns)
	        AND (
	          candidate_service.bound_node_id=@node_id
	          OR (
	            SELECT COUNT(*)
	            FROM service_jobs occupied_service
	            JOIN jobs occupied_job ON occupied_job.job_id=occupied_service.job_id
	            WHERE occupied_service.bound_node_id=@node_id
	              AND (
	                (occupied_job.state=@job_queued AND occupied_service.desired_state=@desired_running)
	                OR occupied_job.state IN (@job_claimed, @job_running, @job_stopping, @job_removal_pending, @job_agent_cleaned)
	              )
	          ) < (
	            SELECT max_service_slots FROM nodes WHERE node_id=@node_id
	          )
	        )
	      )
	    )
	    AND NOT EXISTS (
	      SELECT 1 FROM attempts prior
	      WHERE prior.node_id=@node_id
	        AND (prior.boot_session_id<>@boot_session_id OR (
	          prior.authority_generation<>@authority_generation
	          AND EXISTS (SELECT 1 FROM node_generation_catalog enrolled WHERE enrolled.node_id=@node_id)
	        ))
	        AND NOT EXISTS (SELECT 1 FROM node_generation_residents resident
	          JOIN node_generations session ON session.node_id=resident.node_id AND session.generation_id=resident.generation_id
	          WHERE resident.attempt_id=prior.attempt_id AND resident.node_id=prior.node_id
	            AND resident.job_id=prior.job_id AND resident.boot_session_id=prior.boot_session_id
	            AND resident.authority_generation=prior.authority_generation AND resident.fencing_token=prior.fencing_token
	            AND session.role='retiring' AND session.boot_session_id=prior.boot_session_id
	            AND session.authority_generation=prior.authority_generation
 AND COALESCE(json_extract(session.registration_json,'$.system_boot_id'),'')=COALESCE((SELECT json_extract(p.registration_json,'$.system_boot_id') FROM node_generations p WHERE p.node_id=session.node_id AND p.role='primary'),'') )
	        AND prior.state IN (@attempt_claimed, @attempt_running, @attempt_awaiting_input)
	    )
	    %s
	    AND NOT EXISTS (
      SELECT 1 FROM job_tags jt
      WHERE jt.job_id=j.job_id
	        AND NOT EXISTS (
	          SELECT 1 FROM node_tags nt WHERE nt.node_id=@node_id AND nt.tag=jt.tag
	        )
    )
	    AND NOT EXISTS (
	      SELECT 1 FROM job_required_capabilities required
	      WHERE required.job_id=j.job_id
	        AND NOT EXISTS (
	          SELECT 1
	          FROM json_each(CAST((SELECT capabilities_json FROM nodes WHERE node_id=@node_id) AS TEXT)) advertised
	          WHERE advertised.key=required.capability AND advertised.value=1
	        )
	    )
  ORDER BY CASE
	WHEN @class='service' AND candidate_service.bound_node_id=@node_id THEN 0
	ELSE 1
  END, j.created_ns, j.job_id
  LIMIT 1
`

func claimCandidateArguments(nodeID, bootSessionID, class string, now time.Time, authorityGeneration int64, exclusionArguments []any) []any {
	arguments := []any{
		sql.Named("job_claimed", contract.JobClaimed),
		sql.Named("now_ns", now.UnixNano()),
		sql.Named("job_queued", contract.JobQueued),
		sql.Named("class", class),
		sql.Named("node_id", nodeID),
		sql.Named("boot_session_id", bootSessionID),
		sql.Named("authority_generation", authorityGeneration),
		sql.Named("desired_running", contract.ServiceDesiredRunning),
		sql.Named("attempt_claimed", contract.AttemptClaimed),
		sql.Named("attempt_running", contract.AttemptRunning),
		sql.Named("attempt_awaiting_input", contract.AttemptAwaitingInput),
		sql.Named("job_running", contract.JobRunning),
		sql.Named("job_stopping", contract.JobStopping),
		sql.Named("job_removal_pending", contract.JobRemovalPending),
		sql.Named("job_agent_cleaned", contract.JobAgentCleaned),
	}
	return append(arguments, exclusionArguments...)
}

func claimExclusion(jobIDs []string) (string, []any, error) {
	if len(jobIDs) == 0 {
		return "", nil, nil
	}
	seen := make(map[string]struct{}, len(jobIDs))
	placeholders := make([]string, 0, len(jobIDs))
	arguments := make([]any, 0, len(jobIDs))
	for _, jobID := range jobIDs {
		jobID = strings.TrimSpace(jobID)
		if jobID == "" {
			return "", nil, protocolError(contract.ErrorInvalidRequest, "excluded job IDs cannot be empty")
		}
		if _, exists := seen[jobID]; exists {
			continue
		}
		seen[jobID] = struct{}{}
		name := fmt.Sprintf("excluded_job_%d", len(placeholders))
		placeholders = append(placeholders, "@"+name)
		arguments = append(arguments, sql.Named(name, jobID))
	}
	return "AND j.job_id NOT IN (" + strings.Join(placeholders, ", ") + ")", arguments, nil
}

func (s *Store) RenewLease(ctx context.Context, identityNodeID, jobID, attemptID, fencingToken string) (AttemptLease, error) {
	write, err := s.beginWriteTransaction(ctx, nil)
	if err != nil {
		return AttemptLease{}, internalError(err, "begin lease renewal")
	}
	tx := write.tx
	defer write.rollback()
	ctx = write.ctx
	attempt, err := readAttemptAuthority(ctx, tx, attemptID)
	if err != nil {
		return AttemptLease{}, err
	}
	if err := validateAttemptAuthority(identityNodeID, jobID, attemptID, fencingToken, attempt); err != nil {
		return AttemptLease{}, err
	}
	now := write.at
	canceled, settleBy, err := cancellationDeadline(ctx, tx, jobID)
	if err != nil {
		return AttemptLease{}, err
	}
	// Settlement keeps a lost attempt's lease time, so a lease longer than the
	// cancel deadline can still be running here. The node has lost authority
	// all the same and must stop at once, as completion tells it (#1045).
	if attempt.state == contract.AttemptLost {
		return AttemptLease{}, protocolError(contract.ErrorLeaseExpired, "attempt lease has expired")
	}
	if attempt.state != contract.AttemptClaimed && attempt.state != contract.AttemptRunning && attempt.state != contract.AttemptAwaitingInput {
		return AttemptLease{}, protocolError(contract.ErrorConflict, "attempt is terminal")
	}
	leaseExpired, err := attemptLeaseExpired(ctx, now, attempt)
	if err != nil {
		return AttemptLease{}, err
	}
	if leaseExpired || (canceled && !now.Before(settleBy)) {
		if err := expireAttempt(ctx, tx, attempt, now, s.restartJitter); err != nil {
			return AttemptLease{}, err
		}
		if err := write.commit(); err != nil {
			return AttemptLease{}, internalError(err, "commit lease expiry")
		}
		return AttemptLease{}, protocolError(contract.ErrorLeaseExpired, "attempt lease has expired")
	}
	directive, err := readAttemptDirective(ctx, tx, jobID, attemptID)
	if err != nil {
		return AttemptLease{}, err
	}
	var interruptionReason InterruptionReason
	var interruptionKey string
	if directive == AttemptDirectiveRestart && attempt.spec.Restartable {
		if err := tx.QueryRowContext(ctx, "SELECT interruption_request_reason, interruption_request_key FROM attempts WHERE attempt_id=?", attemptID).Scan(&interruptionReason, &interruptionKey); err != nil {
			return AttemptLease{}, internalError(err, "read one-shot restart directive identity")
		}
	}
	expires := canonicalTime(now.Add(s.leaseDuration))
	if canceled {
		if settleBy.Before(expires) {
			expires = settleBy
		}
	}
	nextState := attempt.state
	if attempt.state == contract.AttemptClaimed && attempt.spec.Kind != contract.JobKindOCI && !canceled {
		nextState = contract.AttemptRunning
	}
	leaseBoot, leaseDeadline := attemptLeaseDeadline(ctx, now, expires)
	_, err = tx.ExecContext(ctx, "UPDATE attempts SET state=?, lease_expires_ns=?, lease_boot_id=?, lease_deadline_ns=?, updated_ns=?, last_renewal_ns=? WHERE attempt_id=?", nextState, expires.UnixNano(), leaseBoot, leaseDeadline, now.UnixNano(), now.UnixNano(), attemptID)
	if err != nil {
		return AttemptLease{}, internalError(err, "renew attempt lease")
	}
	if attempt.state == contract.AttemptClaimed && attempt.spec.Kind != contract.JobKindOCI && !canceled {
		if err := promoteExecution(ctx, tx, attemptID, now); err != nil {
			return AttemptLease{}, internalError(err, "acknowledge renewed job execution")
		}
	}
	if err := establishHealth(ctx, tx, attemptID, healthFromRenewal, now); err != nil {
		return AttemptLease{}, err
	}
	if err := write.commit(); err != nil {
		return AttemptLease{}, internalError(err, "commit lease renewal")
	}
	return AttemptLease{
		AttemptID: attemptID, FencingToken: fencingToken, LeaseExpires: expires,
		LeaseTTL: expires.Sub(now), Directive: directive, SleepCreditBoot: leaseSleepCreditBoot(ctx),
		InterruptionReason: interruptionReason, InterruptionRequestKey: interruptionKey,
	}, nil
}

// ObserveAttemptImage records the immutable image/runtime identity selected
// for an OCI attempt. Identical replay is a no-op; a different observation is
// an idempotency conflict.
func (s *Store) ObserveAttemptImage(ctx context.Context, identityNodeID, jobID, attemptID string, request ImageObservationRequest) (Job, error) {
	if err := validateImageObservation(request); err != nil {
		return Job{}, err
	}
	requestJSON, err := json.Marshal(imageObservationIdentityFromRequest(request))
	if err != nil {
		return Job{}, internalError(err, "encode image observation")
	}
	hash := sha256.Sum256(requestJSON)
	observationHash := hex.EncodeToString(hash[:])
	jobIdentityJSON, err := json.Marshal(jobImageIdentityFromRequest(request))
	if err != nil {
		return Job{}, internalError(err, "encode job image identity")
	}
	jobHash := sha256.Sum256(jobIdentityJSON)
	jobObservationHash := hex.EncodeToString(jobHash[:])
	write, err := s.beginWriteTransaction(ctx, nil)
	if err != nil {
		return Job{}, internalError(err, "begin image observation")
	}
	tx := write.tx
	defer write.rollback()
	ctx = write.ctx
	attempt, err := readAttemptAuthority(ctx, tx, attemptID)
	if err != nil {
		return Job{}, err
	}
	if err := validateAttemptEvidence(identityNodeID, jobID, attemptID, request.FencingToken, attempt); err != nil {
		return Job{}, err
	}
	if attempt.spec.Kind != contract.JobKindOCI || attempt.spec.Execution.OCI == nil {
		return Job{}, protocolError(contract.ErrorConflict, "image observation is only valid for OCI attempts")
	}
	if request.SubmittedReference != attempt.spec.Execution.OCI.Image.Reference {
		return Job{}, protocolError(contract.ErrorInvalidRequest, "submitted_reference does not match the job")
	}
	if attempt.spec.Execution.OCI.Image.Digest != nil && request.TopLevelDigest != *attempt.spec.Execution.OCI.Image.Digest {
		return Job{}, protocolError(contract.ErrorInvalidRequest, "top_level_digest does not match the pinned job digest")
	}
	if attempt.imageObservationHash.Valid {
		if attempt.imageObservationHash.String != observationHash {
			return Job{}, protocolError(contract.ErrorIdempotencyConflict, "image observation conflicts with the accepted identity")
		}
		return getJobByID(ctx, tx, jobID, write.at)
	}
	canceled, _, err := cancellationDeadline(ctx, tx, jobID)
	if err != nil {
		return Job{}, err
	}
	if canceled {
		return Job{}, protocolError(contract.ErrorConflict, "pending cancellation forbids image observation")
	}
	if err := validateAttemptAuthority(identityNodeID, jobID, attemptID, request.FencingToken, attempt); err != nil {
		return Job{}, err
	}
	now := write.at
	leaseExpired, err := attemptLeaseExpired(ctx, now, attempt)
	if err != nil {
		return Job{}, err
	}
	if leaseExpired {
		if err := expireAttempt(ctx, tx, attempt, now, s.restartJitter); err != nil {
			return Job{}, err
		}
		if err := write.commit(); err != nil {
			return Job{}, internalError(err, "commit image observation lease expiry")
		}
		return Job{}, protocolError(contract.ErrorLeaseExpired, "attempt lease has expired")
	}
	if attempt.state != contract.AttemptClaimed {
		return Job{}, protocolError(contract.ErrorConflict, "image observation must precede Started")
	}
	if attempt.jobImageResolutionHash.Valid && attempt.jobImageResolutionHash.String != jobObservationHash {
		return Job{}, protocolError(contract.ErrorIdempotencyConflict, "image observation conflicts with the job's resolved image identity")
	}
	resolvedAt := now
	if attempt.jobImageResolutionHash.Valid {
		var resolutionJSON []byte
		if err := tx.QueryRowContext(ctx, `SELECT image_resolution_json FROM jobs WHERE job_id=?`, jobID).Scan(&resolutionJSON); err != nil {
			return Job{}, internalError(err, "read job image resolution")
		}
		var resolution jobImageResolution
		if err := json.Unmarshal(resolutionJSON, &resolution); err != nil {
			return Job{}, internalError(err, "decode job image resolution")
		}
		resolvedAt = resolution.ResolvedAt
	}
	evidence := OCIImageEvidence{
		SubmittedReference: request.SubmittedReference, TopLevelDigest: request.TopLevelDigest,
		TopLevelMediaType: request.TopLevelMediaType, IndexDigest: request.IndexDigest,
		PlatformManifestDigest: request.PlatformManifestDigest, Platform: request.Platform,
		RuntimeHandler: request.RuntimeHandler, Snapshotter: request.Snapshotter, ResolvedAt: resolvedAt,
	}
	evidenceJSON, err := json.Marshal(evidence)
	if err != nil {
		return Job{}, internalError(err, "encode accepted image observation")
	}
	if !attempt.jobImageResolutionHash.Valid {
		resolutionJSON, err := json.Marshal(jobImageResolution{
			TopLevelDigest: request.TopLevelDigest, TopLevelMediaType: request.TopLevelMediaType,
			IndexDigest: request.IndexDigest, ResolvedAt: resolvedAt,
		})
		if err != nil {
			return Job{}, internalError(err, "encode job image resolution")
		}
		result, err := tx.ExecContext(ctx, `UPDATE jobs SET image_resolution_json=?, image_resolution_hash=?
			WHERE job_id=? AND image_resolution_hash IS NULL`, resolutionJSON, jobObservationHash, jobID)
		if err != nil {
			return Job{}, internalError(err, "store job image resolution")
		}
		if rows, err := result.RowsAffected(); err != nil || rows != 1 {
			if err != nil {
				return Job{}, internalError(err, "confirm job image resolution")
			}
			return Job{}, protocolError(contract.ErrorIdempotencyConflict, "job image resolution was already accepted")
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE attempts SET image_observation_json=?, image_observation_hash=?, updated_ns=? WHERE attempt_id=?`,
		evidenceJSON, observationHash, now.UnixNano(), attemptID); err != nil {
		return Job{}, internalError(err, "store image observation")
	}
	job, err := getJobByID(ctx, tx, jobID, now)
	if err != nil {
		return Job{}, internalError(err, "read image-observed job")
	}
	if err := write.commit(); err != nil {
		return Job{}, internalError(err, "commit image observation")
	}
	return job, nil
}

type imageObservationIdentity struct {
	SubmittedReference     string      `json:"submitted_reference"`
	TopLevelDigest         string      `json:"top_level_digest"`
	TopLevelMediaType      string      `json:"top_level_media_type"`
	IndexDigest            *string     `json:"index_digest,omitempty"`
	PlatformManifestDigest string      `json:"platform_manifest_digest"`
	Platform               OCIPlatform `json:"platform"`
	RuntimeHandler         string      `json:"runtime_handler"`
	Snapshotter            string      `json:"snapshotter"`
}

type jobImageIdentity struct {
	TopLevelDigest    string  `json:"top_level_digest"`
	TopLevelMediaType string  `json:"top_level_media_type"`
	IndexDigest       *string `json:"index_digest,omitempty"`
}

type jobImageResolution struct {
	TopLevelDigest    string    `json:"top_level_digest"`
	TopLevelMediaType string    `json:"top_level_media_type"`
	IndexDigest       *string   `json:"index_digest,omitempty"`
	ResolvedAt        time.Time `json:"resolved_at"`
}

func jobImageIdentityFromRequest(request ImageObservationRequest) jobImageIdentity {
	return jobImageIdentity{
		TopLevelDigest: request.TopLevelDigest, TopLevelMediaType: request.TopLevelMediaType,
		IndexDigest: request.IndexDigest,
	}
}

func imageObservationIdentityFromRequest(request ImageObservationRequest) imageObservationIdentity {
	return imageObservationIdentity{
		SubmittedReference: request.SubmittedReference, TopLevelDigest: request.TopLevelDigest,
		TopLevelMediaType: request.TopLevelMediaType, IndexDigest: request.IndexDigest,
		PlatformManifestDigest: request.PlatformManifestDigest, Platform: request.Platform,
		RuntimeHandler: request.RuntimeHandler, Snapshotter: request.Snapshotter,
	}
}

// StartAttempt durably acknowledges payload start. OCI requires an image
// observation; process renewal/logging may already have promoted running, but
// neither is evidence that the process runner acknowledged start.
func (s *Store) StartAttempt(ctx context.Context, identityNodeID, jobID, attemptID string, request StartedRequest) (Job, error) {
	if request.FencingToken == "" {
		return Job{}, protocolError(contract.ErrorInvalidRequest, "fencing_token is required")
	}
	write, err := s.beginWriteTransaction(ctx, nil)
	if err != nil {
		return Job{}, internalError(err, "begin Started acknowledgement")
	}
	tx := write.tx
	defer write.rollback()
	ctx = write.ctx
	attempt, err := readAttemptAuthority(ctx, tx, attemptID)
	if err != nil {
		return Job{}, err
	}
	if err := validateAttemptAuthority(identityNodeID, jobID, attemptID, request.FencingToken, attempt); err != nil {
		return Job{}, err
	}
	if attempt.spec.Kind != contract.JobKindOCI && attempt.spec.Kind != contract.JobKindProcess {
		return Job{}, protocolError(contract.ErrorConflict, "Started is only valid for OCI or process attempts")
	}
	now := write.at
	leaseExpired, err := attemptLeaseExpired(ctx, now, attempt)
	if err != nil {
		return Job{}, err
	}
	if leaseExpired {
		if err := expireAttempt(ctx, tx, attempt, now, s.restartJitter); err != nil {
			return Job{}, err
		}
		if err := write.commit(); err != nil {
			return Job{}, internalError(err, "commit Started lease expiry")
		}
		return Job{}, protocolError(contract.ErrorLeaseExpired, "attempt lease has expired")
	}
	if attempt.startedNS.Valid {
		return getJobByID(ctx, tx, jobID, now)
	}
	canceled, _, err := cancellationDeadline(ctx, tx, jobID)
	if err != nil {
		return Job{}, err
	}
	if canceled {
		return Job{}, protocolError(contract.ErrorConflict, "pending cancellation forbids Started acknowledgement")
	}
	if attempt.state != contract.AttemptClaimed && !(attempt.spec.Kind == contract.JobKindProcess && attempt.state == contract.AttemptRunning) {
		return Job{}, protocolError(contract.ErrorConflict, "attempt cannot accept Started")
	}
	startedAt := now
	imageJSON := attempt.imageObservationJSON
	if attempt.spec.Kind == contract.JobKindOCI {
		if len(attempt.imageObservationJSON) == 0 {
			return Job{}, protocolError(contract.ErrorConflict, "OCI attempt has no fenced image observation")
		}
		var image OCIImageEvidence
		if err := json.Unmarshal(attempt.imageObservationJSON, &image); err != nil {
			return Job{}, internalError(err, "decode image observation for Started")
		}
		if !startedAt.After(image.ResolvedAt) {
			startedAt = image.ResolvedAt.Add(time.Nanosecond)
		}
		image.StartedAt = &startedAt
		imageJSON, err = json.Marshal(image)
		if err != nil {
			return Job{}, internalError(err, "encode Started image evidence")
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE attempts SET state=?, started_ns=?, image_observation_json=?, updated_ns=? WHERE attempt_id=?`,
		contract.AttemptRunning, startedAt.UnixNano(), imageJSON, now.UnixNano(), attemptID); err != nil {
		return Job{}, internalError(err, "acknowledge Started attempt")
	}
	if err := promoteExecution(ctx, tx, attemptID, now); err != nil {
		return Job{}, internalError(err, "acknowledge Started job")
	}
	if err := establishHealth(ctx, tx, attemptID, healthFromStarted, now); err != nil {
		return Job{}, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE computer_job_projections SET chown=0
		WHERE job_id=? AND current=1 AND chown=1`, jobID); err != nil {
		return Job{}, internalError(err, "complete Computer ownership migration")
	}
	job, err := getJobByID(ctx, tx, jobID, now)
	if err != nil {
		return Job{}, internalError(err, "read Started job")
	}
	if err := write.commit(); err != nil {
		return Job{}, internalError(err, "commit Started acknowledgement")
	}
	return job, nil
}

func validateImageObservation(request ImageObservationRequest) error {
	if request.FencingToken == "" || strings.TrimSpace(request.SubmittedReference) == "" ||
		strings.TrimSpace(request.TopLevelMediaType) == "" || strings.TrimSpace(request.RuntimeHandler) == "" ||
		strings.TrimSpace(request.Snapshotter) == "" || strings.TrimSpace(request.Platform.OS) == "" ||
		strings.TrimSpace(request.Platform.Architecture) == "" {
		return protocolError(contract.ErrorInvalidRequest, "image observation fields must be non-empty")
	}
	for name, digest := range map[string]string{
		"top_level_digest": request.TopLevelDigest, "platform_manifest_digest": request.PlatformManifestDigest,
	} {
		if !validOCIDigest(digest) {
			return protocolError(contract.ErrorInvalidRequest, "%s must be a lowercase OCI SHA-256 digest", name)
		}
	}
	if request.IndexDigest != nil && !validOCIDigest(*request.IndexDigest) {
		return protocolError(contract.ErrorInvalidRequest, "index_digest must be a lowercase OCI SHA-256 digest")
	}
	return nil
}

func validOCIDigest(value string) bool {
	return strings.HasPrefix(value, "sha256:") && validSHA256(strings.TrimPrefix(value, "sha256:"))
}

// SetAttemptPublication applies the absolute publication state of one
// authoritative service attempt. Unlike evidence writes, publication
// is never replayable after authority or attempt lifecycle ends.
func (s *Store) SetAttemptPublication(
	ctx context.Context,
	identityNodeID, jobID, attemptID string,
	request PublicationRequest,
) (Job, error) {
	if request.FencingToken == "" || request.Ready == nil {
		return Job{}, protocolError(contract.ErrorInvalidRequest, "fencing_token and ready are required")
	}
	write, err := s.beginWriteTransaction(ctx, nil)
	if err != nil {
		return Job{}, internalError(err, "begin publication mutation")
	}
	tx := write.tx
	defer write.rollback()
	ctx = write.ctx

	attempt, err := readAttemptAuthority(ctx, tx, attemptID)
	if err != nil {
		return Job{}, err
	}
	if err := validateAttemptAuthority(identityNodeID, jobID, attemptID, request.FencingToken, attempt); err != nil {
		return Job{}, err
	}
	if attempt.state != contract.AttemptClaimed && attempt.state != contract.AttemptRunning && attempt.state != contract.AttemptAwaitingInput {
		return Job{}, protocolError(contract.ErrorConflict, "attempt is terminal")
	}

	now := write.at
	leaseExpired, err := attemptLeaseExpired(ctx, now, attempt)
	if err != nil {
		return Job{}, err
	}
	if leaseExpired {
		if err := expireAttempt(ctx, tx, attempt, now, s.restartJitter); err != nil {
			return Job{}, err
		}
		if err := write.commit(); err != nil {
			return Job{}, internalError(err, "commit publication lease expiry")
		}
		return Job{}, protocolError(contract.ErrorLeaseExpired, "attempt lease has expired")
	}

	var publishedPort sql.NullInt64
	var computerProjection bool
	err = tx.QueryRowContext(ctx, `SELECT service_jobs.published_port,
		EXISTS(SELECT 1 FROM computer_job_projections WHERE computer_job_projections.job_id=service_jobs.job_id)
		FROM service_jobs WHERE service_jobs.job_id=?`, jobID).Scan(&publishedPort, &computerProjection)
	if errors.Is(err, sql.ErrNoRows) {
		return Job{}, protocolError(contract.ErrorConflict, "publication is not applicable to this job")
	}
	if err != nil {
		return Job{}, internalError(err, "read service publication applicability")
	}
	if !publishedPort.Valid && !computerProjection {
		return Job{}, protocolError(contract.ErrorConflict, "publication is not applicable to this job")
	}
	if computerProjection {
		if *request.Ready {
			if request.DisplayEndpoint == nil || !validComputerDisplayEndpoint(*request.DisplayEndpoint) {
				return Job{}, protocolError(contract.ErrorInvalidRequest, "ready Computer publication requires an exact private display_endpoint")
			}
		} else if request.DisplayEndpoint != nil {
			return Job{}, protocolError(contract.ErrorInvalidRequest, "withdrawn Computer publication cannot include display_endpoint")
		}
	} else if request.DisplayEndpoint != nil {
		return Job{}, protocolError(contract.ErrorInvalidRequest, "display_endpoint is applicable only to Computers")
	}
	if request.SubmitIntentRevision != nil {
		if !computerProjection || !*request.Ready || *request.SubmitIntentRevision < 0 {
			return Job{}, protocolError(contract.ErrorInvalidRequest,
				"submit_intent_revision is applicable only to a ready Computer publication and must be non-negative")
		}
		// A submission change clears readiness in the same transaction that
		// advances the revision, so readiness earned under an older revision
		// must not restore the screen the change withdrew (wefty #559).
		var currentRevision int64
		if err := tx.QueryRowContext(ctx, `SELECT computers.submit_intent_revision
			FROM computer_job_projections JOIN computers ON computers.computer_id=computer_job_projections.computer_id
			WHERE computer_job_projections.job_id=?`, jobID).Scan(&currentRevision); err != nil {
			return Job{}, internalError(err, "read Computer submission revision for publication")
		}
		if currentRevision != *request.SubmitIntentRevision {
			return Job{}, protocolErrorWithDetails(contract.ErrorStalePolicyRevision,
				map[string]any{"expected_revision": currentRevision, "observed_revision": *request.SubmitIntentRevision},
				"Computer readiness was earned under a superseded submission revision")
		}
	}

	var targetAttempt any
	var displayEndpoint any
	if *request.Ready {
		targetAttempt = attemptID
		if request.DisplayEndpoint != nil {
			displayEndpoint = *request.DisplayEndpoint
		}
	}
	result, err := tx.ExecContext(ctx, `UPDATE service_jobs
		SET published_attempt_id=?,
			healthy_since_ns=CASE WHEN ? THEN healthy_since_ns ELSE NULL END,
			display_endpoint=?
		WHERE job_id=? AND (published_attempt_id IS NOT ? OR display_endpoint IS NOT ?)`,
		targetAttempt, *request.Ready, displayEndpoint, jobID, targetAttempt, displayEndpoint)
	if err != nil {
		return Job{}, internalError(err, "write service publication")
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return Job{}, internalError(err, "read service publication result")
	}
	if changed > 0 {
		if _, err := tx.ExecContext(ctx, "UPDATE jobs SET updated_ns=? WHERE job_id=?", now.UnixNano(), jobID); err != nil {
			return Job{}, internalError(err, "timestamp service publication")
		}
	}

	if *request.Ready {
		if err := establishHealth(ctx, tx, attemptID, healthFromPublication, now); err != nil {
			return Job{}, err
		}
	}

	job, err := getJobByID(ctx, tx, jobID, now)
	if err != nil {
		return Job{}, internalError(err, "read published job")
	}
	if err := write.commit(); err != nil {
		return Job{}, internalError(err, "commit publication mutation")
	}
	return job, nil
}

func validComputerDisplayEndpoint(value string) bool {
	parsed, err := url.Parse(value)
	return err == nil && parsed.Scheme == "ws" && parsed.Host != "" && parsed.Path == contract.ComputerDisplayWebSocketPath &&
		parsed.RawQuery == "" && parsed.Fragment == "" && parsed.User == nil
}

func readAttemptDirective(ctx context.Context, tx *sql.Tx, jobID, attemptID string) (AttemptDirective, error) {
	canceled, _, err := cancellationDeadline(ctx, tx, jobID)
	if err != nil {
		return "", err
	}
	if canceled {
		return AttemptDirectiveCancel, nil
	}
	var interruptionKey sql.NullString
	if err := tx.QueryRowContext(ctx, "SELECT interruption_request_key FROM attempts WHERE attempt_id=? AND job_id=?", attemptID, jobID).Scan(&interruptionKey); err != nil {
		return "", internalError(err, "read one-shot interruption directive")
	}
	if interruptionKey.Valid {
		return AttemptDirectiveRestart, nil
	}
	var desiredState string
	var restartRequested bool
	err = tx.QueryRowContext(ctx, `
SELECT service_jobs.desired_state, EXISTS (
  SELECT 1
  FROM service_restart_requests
  JOIN attempts ON attempts.attempt_id=?
  WHERE service_restart_requests.job_id=service_jobs.job_id
    AND service_restart_requests.created_ns >= attempts.created_ns
)
FROM service_jobs
WHERE service_jobs.job_id=?`, attemptID, jobID).Scan(&desiredState, &restartRequested)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", internalError(err, "read attempt directive")
	}
	if desiredState == "stopped" {
		return AttemptDirectiveStop, nil
	}
	if desiredState == "running" && restartRequested {
		return AttemptDirectiveRestart, nil
	}
	return "", nil
}

// AppendLogs accepts a provenance-authenticated batch and owns idempotency for
// log-event keys.
// Identical event replays are acknowledged without changing the authoritative
// event rows. A conflicting replay is rejected.
func (s *Store) AppendLogs(ctx context.Context, identityNodeID, jobID, attemptID string, request AppendLogsRequest) (AppendLogsResponse, error) {
	if request.FencingToken == "" {
		return AppendLogsResponse{}, protocolError(contract.ErrorInvalidRequest, "fencing_token is required")
	}
	if len(request.Events) == 0 || len(request.Events) > MaxLogBatchEvents {
		return AppendLogsResponse{}, protocolError(contract.ErrorInvalidRequest, "events must contain between 1 and %d entries", MaxLogBatchEvents)
	}

	write, err := s.beginWriteTransaction(ctx, nil)
	if err != nil {
		return AppendLogsResponse{}, internalError(err, "begin log append")
	}
	tx := write.tx
	defer write.rollback()
	ctx = write.ctx
	attempt, err := readAttemptAuthority(ctx, tx, attemptID)
	if err != nil {
		return AppendLogsResponse{}, err
	}
	var removalExists bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM service_removals WHERE job_id=?)`, jobID).Scan(&removalExists); err != nil {
		return AppendLogsResponse{}, internalError(err, "read service removal before log append")
	}
	if removalExists {
		return AppendLogsResponse{}, protocolError(contract.ErrorConflict, "service removal has revoked log authority")
	}
	if err := validateAttemptEvidence(identityNodeID, jobID, attemptID, request.FencingToken, attempt); err != nil {
		return AppendLogsResponse{}, err
	}
	canceled, _, err := cancellationDeadline(ctx, tx, jobID)
	if err != nil {
		return AppendLogsResponse{}, err
	}
	hasAuthority := validateAttemptAuthority(identityNodeID, jobID, attemptID, request.FencingToken, attempt) == nil
	now := write.at
	leaseExpired, err := attemptLeaseExpired(ctx, now, attempt)
	if err != nil {
		return AppendLogsResponse{}, err
	}
	if leaseExpired {
		if err := expireAttempt(ctx, tx, attempt, now, s.restartJitter); err != nil {
			return AppendLogsResponse{}, err
		}
		if attempt.state == contract.AttemptClaimed || attempt.state == contract.AttemptRunning || attempt.state == contract.AttemptAwaitingInput {
			attempt.state = contract.AttemptLost
			attempt.updatedAt = now
		}
	}
	lateWindowExpired := attempt.state == contract.AttemptLost && now.After(attempt.updatedAt.Add(s.lateEvidenceWindow))

	type eventKey struct {
		stream   contract.LogStream
		sequence uint64
	}
	type preparedEvent struct {
		event       contract.LogEvent
		endSequence uint64
		raw         []byte
	}
	seen := make(map[eventKey][]byte, len(request.Events))
	// recorded is each stream's durable high-water mark before this batch;
	// next is the sequence this batch must continue with. Neither reads the
	// retained rows, which log retention may already have deleted.
	recorded := make(map[contract.LogStream]int64, 2)
	next := make(map[contract.LogStream]int64, 2)
	newEvents := make([]preparedEvent, 0, len(request.Events))

	for _, input := range request.Events {
		event := input
		if err := validateLogEvent(attemptID, event); err != nil {
			return AppendLogsResponse{}, err
		}
		event.Timestamp = canonicalTime(event.Timestamp)
		originalRaw, err := json.Marshal(event)
		if err != nil {
			return AppendLogsResponse{}, internalError(err, "encode source log event")
		}
		if lateWindowExpired {
			event = lateEvidenceGap(event, originalRaw)
		}
		raw, err := json.Marshal(event)
		if err != nil {
			return AppendLogsResponse{}, internalError(err, "encode log event")
		}
		key := eventKey{stream: event.Stream, sequence: event.Sequence}
		if prior, ok := seen[key]; ok {
			if !bytes.Equal(prior, raw) {
				return AppendLogsResponse{}, protocolError(contract.ErrorIdempotencyConflict, "log event (%s, %d) conflicts within the batch", event.Stream, event.Sequence)
			}
			continue
		}
		seen[key] = raw

		through, ok := recorded[event.Stream]
		if !ok {
			through, err = readLogContinuity(ctx, tx, attemptID, event.Stream)
			if err != nil {
				return AppendLogsResponse{}, err
			}
			recorded[event.Stream] = through
		}
		endSequence := logEventEndSequence(event)
		if int64(event.Sequence) <= through {
			// A replay of an accepted range. Content is compared wherever the
			// accepted row is still retained; once retention has deleted it,
			// the recorded high-water mark alone answers the replay.
			if int64(endSequence) > through {
				return AppendLogsResponse{}, protocolError(contract.ErrorConflict, "log stream %s event %d..%d extends past the accepted sequence %d", event.Stream, event.Sequence, endSequence, through)
			}
			if err := checkRetainedLogReplay(ctx, tx, attemptID, event, endSequence, originalRaw, raw); err != nil {
				return AppendLogsResponse{}, err
			}
			continue
		}

		expected, ok := next[event.Stream]
		if !ok {
			expected = through + 1
		}
		if int64(event.Sequence) != expected {
			return AppendLogsResponse{}, protocolError(contract.ErrorConflict, "log stream %s expected sequence %d, got %d", event.Stream, expected, event.Sequence)
		}
		next[event.Stream] = int64(endSequence) + 1
		newEvents = append(newEvents, preparedEvent{event: event, endSequence: endSequence, raw: raw})
	}
	acknowledged := make(map[contract.LogStream]uint64, len(recorded))
	for stream, through := range recorded {
		if following, ok := next[stream]; ok {
			through = following - 1
		}
		acknowledged[stream] = uint64(through)
	}

	// Already-accepted events remain replayable after authority loss.
	if len(newEvents) == 0 {
		if err := write.commit(); err != nil {
			return AppendLogsResponse{}, internalError(err, "commit log replay")
		}
		return AppendLogsResponse{Acknowledged: acknowledged, AttemptState: attempt.state}, nil
	}
	if attempt.state == contract.AttemptLost {
	} else if attempt.state != contract.AttemptClaimed && attempt.state != contract.AttemptRunning && attempt.state != contract.AttemptAwaitingInput {
		return AppendLogsResponse{}, protocolError(contract.ErrorConflict, "attempt is terminal")
	}

	for _, prepared := range newEvents {
		event := prepared.event
		storedBytes := event.Bytes
		if event.Gap != nil {
			storedBytes = []byte{}
		}
		// The payload is stored once, raw; the document keeps every other
		// field, and every read rebuilds the event from the two.
		document, err := storedLogEventDocument(event)
		if err != nil {
			return AppendLogsResponse{}, internalError(err, "encode stored log event")
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO log_events(job_id, attempt_id, stream, sequence, sequence_end, timestamp_ns, bytes, event_json)
VALUES(?, ?, ?, ?, ?, ?, ?, ?)`, jobID, attemptID, event.Stream, event.Sequence, prepared.endSequence, event.Timestamp.UnixNano(), storedBytes, document); err != nil {
			return AppendLogsResponse{}, internalError(err, "store log event")
		}
	}
	for stream, following := range next {
		if err := recordLogContinuity(ctx, tx, attemptID, stream, uint64(following-1)); err != nil {
			return AppendLogsResponse{}, err
		}
	}
	if attempt.state == contract.AttemptClaimed && hasAuthority && attempt.spec.Kind != contract.JobKindOCI && !canceled {
		if _, err := tx.ExecContext(ctx, "UPDATE attempts SET state=?, updated_ns=? WHERE attempt_id=?", contract.AttemptRunning, now.UnixNano(), attemptID); err != nil {
			return AppendLogsResponse{}, internalError(err, "mark logging attempt running")
		}
		if err := promoteExecution(ctx, tx, attemptID, now); err != nil {
			return AppendLogsResponse{}, internalError(err, "mark logging job running")
		}
	}
	// Evidence from a lost or replaced attempt is still retained, but cannot
	// start the current service's stability window.
	if hasAuthority {
		if err := establishHealth(ctx, tx, attemptID, healthFromLogs, now); err != nil {
			return AppendLogsResponse{}, err
		}
	}
	if attempt.state == contract.AttemptClaimed && hasAuthority && attempt.spec.Kind != contract.JobKindOCI && !canceled {
		attempt.state = contract.AttemptRunning
	}
	if _, err := s.enforceJobLogByteRetention(ctx, tx, jobID, now, appendEvictionBudget()); err != nil {
		return AppendLogsResponse{}, err
	}
	if _, err := s.pruneServiceAttemptSummaries(ctx, tx, jobID, now); err != nil {
		return AppendLogsResponse{}, err
	}
	if err := write.commit(); err != nil {
		return AppendLogsResponse{}, internalError(err, "commit log append")
	}
	return AppendLogsResponse{Acknowledged: acknowledged, AttemptState: attempt.state}, nil
}

// GetJobLogs returns one polling page after an opaque reader cursor. The
// internal insertion ordinal is never exposed directly.
func (s *Store) GetJobLogs(ctx context.Context, jobID, cursor string, limit int) (answer LogPage, err error) {
	err = s.withReadSnapshot(ctx, nil, func(ctx context.Context, reads readModel) error {
		answer, err = reads.logs(ctx, jobID, cursor, limit)
		return err
	})
	return
}

func (r *databaseReads) logs(ctx context.Context, jobID, cursor string, limit int) (LogPage, error) {
	if limit < 1 || limit > MaxLogPageLimit {
		return LogPage{}, protocolError(contract.ErrorInvalidRequest, "limit must be between 1 and %d", MaxLogPageLimit)
	}
	if _, err := readJob(ctx, r, jobID); err != nil {
		return LogPage{}, err
	}
	after, err := decodeLogCursor(cursor)
	if err != nil {
		return LogPage{}, err
	}
	rows, err := r.q.QueryContext(ctx, `SELECT ordinal, event_json, bytes FROM log_events
WHERE job_id=? AND ordinal>? ORDER BY ordinal LIMIT ?`, jobID, after, limit)
	if err != nil {
		return LogPage{}, internalError(err, "read job logs")
	}
	defer rows.Close()
	page := LogPage{Events: []contract.LogEvent{}}
	last := after
	// Reserve room for the cursor, truncation marker, and JSON envelope.
	pageBytes := logPageEnvelopeBytes
	for rows.Next() {
		if len(page.Events) > 0 && r.pageCutoffReached() {
			break
		}
		var ordinal int64
		var stored, payload []byte
		if err := rows.Scan(&ordinal, &stored, &payload); err != nil {
			return LogPage{}, internalError(err, "scan job log")
		}
		event, err := decodeStoredLogEvent(stored, payload)
		if err != nil {
			return LogPage{}, internalError(err, "decode authoritative log event")
		}
		// Count the JSON wire size, including base64 expansion, without
		// encoding the payload again inside the Read snapshot.
		document, err := storedLogEventDocument(event)
		if err != nil {
			return LogPage{}, internalError(err, "measure log event")
		}
		eventBytes := len(document) + 1 // Allow a separating comma.
		if len(event.Bytes) != 0 {
			eventBytes += len(`,"bytes":""`) + base64.StdEncoding.EncodedLen(len(event.Bytes))
		}
		if len(page.Events) > 0 && pageBytes+eventBytes > logPageTargetBytes {
			break
		}
		pageBytes += eventBytes
		page.Events = append(page.Events, event)
		last = ordinal
		if pageBytes >= logPageTargetBytes {
			break
		}
	}
	if err := rows.Err(); err != nil {
		return LogPage{}, internalError(err, "iterate job logs")
	}
	if err := rows.Close(); err != nil {
		return LogPage{}, internalError(err, "close job logs")
	}
	observeRead(ctx, "log_page")
	page.NextCursor = encodeLogCursor(last)
	page.Truncation, err = readLogTruncation(ctx, r.q, jobID)
	if err != nil {
		return LogPage{}, err
	}
	return page, nil
}

// RawJobLogJSONL derives JSONL from the authoritative event rows. There is no
// independently retained or append-rewritten raw-log blob.
func (s *Store) RawJobLogJSONL(ctx context.Context, jobID string) (answer []byte, err error) {
	err = s.withReadSnapshot(ctx, nil, func(ctx context.Context, reads readModel) error {
		answer, err = reads.rawLogs(ctx, jobID)
		return err
	})
	return
}

func (r *databaseReads) rawLogs(ctx context.Context, jobID string) ([]byte, error) {
	if _, err := readJob(ctx, r, jobID); err != nil {
		return nil, err
	}
	rows, err := r.q.QueryContext(ctx, "SELECT event_json, bytes FROM log_events WHERE job_id=? ORDER BY ordinal", jobID)
	if err != nil {
		return nil, internalError(err, "read authoritative job log events for JSONL export")
	}
	defer rows.Close()
	var raw bytes.Buffer
	for rows.Next() {
		var stored, payload []byte
		if err := rows.Scan(&stored, &payload); err != nil {
			return nil, internalError(err, "scan authoritative job log event for JSONL export")
		}
		raw.Write(logEventDocument(stored, payload))
		raw.WriteByte('\n')
	}
	if err := rows.Err(); err != nil {
		return nil, internalError(err, "iterate authoritative job log events for JSONL export")
	}
	return raw.Bytes(), nil
}

func validateLogEvent(attemptID string, event contract.LogEvent) error {
	if event.AttemptID != attemptID {
		return protocolError(contract.ErrorAttemptMismatch, "log event attempt_id does not match the request path")
	}
	if event.Stream != contract.LogStdout && event.Stream != contract.LogStderr {
		return protocolError(contract.ErrorInvalidRequest, "log stream %q is invalid", event.Stream)
	}
	if event.Sequence > math.MaxInt64 || (event.Gap != nil && event.Gap.ThroughSequence > math.MaxInt64) {
		return protocolError(contract.ErrorInvalidRequest, "log sequence exceeds the supported range")
	}
	if event.Timestamp.IsZero() {
		return protocolError(contract.ErrorInvalidRequest, "log timestamp is required")
	}
	if event.Gap == nil {
		if len(event.Bytes) == 0 || len(event.Bytes) > MaxLogEventBytes {
			return protocolError(contract.ErrorInvalidRequest, "log event bytes must contain between 1 and %d bytes", MaxLogEventBytes)
		}
		return nil
	}
	if len(event.Bytes) != 0 {
		return protocolError(contract.ErrorInvalidRequest, "log event must contain exactly one of bytes or gap")
	}
	gap := event.Gap
	if gap.ThroughSequence < event.Sequence || gap.LostEventCount != gap.ThroughSequence-event.Sequence+1 || gap.LostByteCount == 0 {
		return protocolError(contract.ErrorInvalidRequest, "log gap range, event count, and byte count are inconsistent")
	}
	if !gap.Reason.Valid() {
		return protocolError(contract.ErrorInvalidRequest, "log gap reason %q is invalid", gap.Reason)
	}
	if gap.SourceEventSHA256 != "" && !validSHA256(gap.SourceEventSHA256) {
		return protocolError(contract.ErrorInvalidRequest, "log gap source_event_sha256 is invalid")
	}
	if gap.Reason == contract.LogGapLateEvidenceWindowExpired && gap.SourceEventSHA256 == "" {
		return protocolError(contract.ErrorInvalidRequest, "late-evidence log gap requires source_event_sha256")
	}
	return nil
}

func logEventEndSequence(event contract.LogEvent) uint64 {
	if event.Gap != nil {
		return event.Gap.ThroughSequence
	}
	return event.Sequence
}

func lateEvidenceGap(event contract.LogEvent, source []byte) contract.LogEvent {
	lostEventCount := uint64(1)
	lostByteCount := uint64(len(event.Bytes))
	throughSequence := event.Sequence
	if event.Gap != nil {
		lostEventCount = event.Gap.LostEventCount
		lostByteCount = event.Gap.LostByteCount
		throughSequence = event.Gap.ThroughSequence
	}
	hash := sha256.Sum256(source)
	event.Bytes = nil
	event.Gap = &contract.LogGap{
		ThroughSequence:   throughSequence,
		LostEventCount:    lostEventCount,
		LostByteCount:     lostByteCount,
		Reason:            contract.LogGapLateEvidenceWindowExpired,
		SourceEventSHA256: hex.EncodeToString(hash[:]),
	}
	return event
}

func encodeLogCursor(after int64) string {
	payload := make([]byte, 9)
	payload[0] = 1
	binary.BigEndian.PutUint64(payload[1:], uint64(after))
	return base64.RawURLEncoding.EncodeToString(payload)
}

func decodeLogCursor(cursor string) (int64, error) {
	if cursor == "" {
		return 0, nil
	}
	payload, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil || len(payload) != 9 || payload[0] != 1 {
		return 0, protocolError(contract.ErrorInvalidRequest, "cursor is invalid")
	}
	after := binary.BigEndian.Uint64(payload[1:])
	if after > math.MaxInt64 {
		return 0, protocolError(contract.ErrorInvalidRequest, "cursor is invalid")
	}
	return int64(after), nil
}

func (s *Store) CompleteAttempt(ctx context.Context, identityNodeID, jobID, attemptID string, request CompletionRequest) (Job, error) {
	outcome, err := s.CompleteAttemptOutcome(ctx, identityNodeID, jobID, attemptID, request)
	return outcome.Job, err
}

// CompletionOutcome is L1's answer to an accepted completion.
type CompletionOutcome struct {
	Job Job
	// Replayed is true for an identical replay of the completion the attempt
	// already recorded; such a call wrote nothing.
	Replayed bool
	// ComputerID names the Computer the completed Job belongs to, or is
	// empty for an ordinary job. The completed attempt's Computer tokens are
	// revoked, and only those.
	ComputerID string
	// owedRevocationID names the attempt-scoped revocation this completion
	// committed as owed; zero for a replay or an ordinary job.
	owedRevocationID int64
}

// CompleteAttemptOutcome is CompleteAttempt that additionally reports whether
// the call was an identical replay and which Computer, if any, the completed
// attempt held tokens for.
func (s *Store) CompleteAttemptOutcome(ctx context.Context, identityNodeID, jobID, attemptID string, request CompletionRequest) (CompletionOutcome, error) {
	if request.FencingToken == "" || request.IdempotencyKey == "" {
		return CompletionOutcome{}, protocolError(contract.ErrorInvalidRequest, "fencing_token and idempotency_key are required")
	}
	if err := validateProcessResult(request.Result); err != nil {
		return CompletionOutcome{}, err
	}
	if err := validateTerminationInitiator(request); err != nil {
		return CompletionOutcome{}, err
	}
	if request.RuntimeQuiescenceEvidence != "" && !validRuntimeQuiescenceEvidence(request.RuntimeQuiescenceEvidence) {
		return CompletionOutcome{}, protocolError(contract.ErrorInvalidRequest, "runtime_quiescence_evidence is not recognized")
	}
	requestJSON, err := json.Marshal(request)
	if err != nil {
		return CompletionOutcome{}, internalError(err, "encode completion")
	}
	hash := sha256.Sum256(requestJSON)
	completionHash := hex.EncodeToString(hash[:])
	resultJSON, err := json.Marshal(request.Result)
	if err != nil {
		return CompletionOutcome{}, internalError(err, "encode process result")
	}
	lastFailureJSON := resultJSON
	if request.Result.SpawnError != nil {
		lastFailureJSON, err = json.Marshal(request.Result.SpawnError)
		if err != nil {
			return CompletionOutcome{}, internalError(err, "encode service spawn failure")
		}
	}

	write, err := s.beginWriteTransaction(ctx, nil)
	if err != nil {
		return CompletionOutcome{}, internalError(err, "begin completion")
	}
	tx := write.tx
	defer write.rollback()
	ctx = write.ctx
	attempt, err := readAttemptAuthority(ctx, tx, attemptID)
	if err != nil {
		return CompletionOutcome{}, err
	}
	var removalExists bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM service_removals WHERE job_id=?)`, jobID).Scan(&removalExists); err != nil {
		return CompletionOutcome{}, internalError(err, "read service removal before completion")
	}
	if removalExists {
		return CompletionOutcome{}, protocolError(contract.ErrorConflict, "service removal has revoked completion authority")
	}
	if err := validateAttemptEvidence(identityNodeID, jobID, attemptID, request.FencingToken, attempt); err != nil {
		return CompletionOutcome{}, err
	}
	if err := validateOCICompletionPhase(attempt, request.Result); err != nil {
		return CompletionOutcome{}, err
	}
	now := write.at
	canceled, settleBy, err := cancellationDeadline(ctx, tx, jobID)
	if err != nil {
		return CompletionOutcome{}, err
	}
	leaseExpired, err := attemptLeaseExpired(ctx, now, attempt)
	if err != nil {
		return CompletionOutcome{}, err
	}
	if (leaseExpired || (canceled && !now.Before(settleBy))) && attempt.state != contract.AttemptLost {
		if err := expireAttempt(ctx, tx, attempt, now, s.restartJitter); err != nil {
			return CompletionOutcome{}, err
		}
		if attempt.state == contract.AttemptClaimed || attempt.state == contract.AttemptRunning || attempt.state == contract.AttemptAwaitingInput {
			attempt.state = contract.AttemptLost
			attempt.updatedAt = now
		}
	}
	if attempt.completionKey.Valid {
		if attempt.completionKey.String != request.IdempotencyKey || attempt.completionHash.String != completionHash {
			return CompletionOutcome{}, protocolError(contract.ErrorIdempotencyConflict, "completion idempotency key or body conflicts with the accepted completion")
		}
		if attempt.state == contract.AttemptLost {
			return CompletionOutcome{}, protocolError(contract.ErrorLeaseExpired, "attempt lease has expired")
		}
		// An identical replay of the completion this attempt recorded. The
		// caller already proved above that it is the Fabric identity bound to
		// the attempt's stable node and holds the attempt's fence, and the
		// hash proves every request byte matches what that node's then-current
		// registration had accepted. Nothing is written (the transaction is
		// never committed), so the registration that has since replaced the
		// one that claimed the attempt is not consulted: node registration only
		// advances, and fencing a replay against it only strands the node's
		// spooled copy of a completion L1 already holds (#553).
		if err := validateCompletionReplayBinding(attemptID, attempt); err != nil {
			return CompletionOutcome{}, err
		}
		job, err := getJobByID(ctx, tx, jobID, now)
		if err != nil {
			return CompletionOutcome{}, internalError(err, "read completed job replay")
		}
		computerID, err := computerForJob(ctx, tx, jobID)
		if err != nil {
			return CompletionOutcome{}, err
		}
		return CompletionOutcome{Job: job, Replayed: true, ComputerID: computerID}, nil
	}
	if attempt.state == contract.AttemptLost {
		lateEvidence := LateResultEvidence{
			Kind: LateResultObservation, Result: &request.Result, Late: true,
			ObservedAt: now, AuthorityLostAt: attempt.updatedAt,
		}
		if now.After(attempt.updatedAt.Add(s.lateEvidenceWindow)) {
			lateEvidence.Kind = LateResultGapKind
			lateEvidence.Result = nil
			lateEvidence.Gap = &LateResultGap{Reason: LateResultGapObservationWindowExpired}
		}
		lateResultJSON, err := json.Marshal(lateEvidence)
		if err != nil {
			return CompletionOutcome{}, internalError(err, "encode late result evidence")
		}
		_, err = tx.ExecContext(ctx, `UPDATE attempts SET completion_key=?, completion_hash=?, late_result_json=?,
			late_result_observed_ns=?, late_result_authority_lost_ns=?, late_result_is_late=1 WHERE attempt_id=?`,
			request.IdempotencyKey, completionHash, lateResultJSON, now.UnixNano(), attempt.updatedAt.UnixNano(), attemptID)
		if err != nil {
			return CompletionOutcome{}, internalError(err, "record late completion evidence")
		}
		if err := write.commit(); err != nil {
			return CompletionOutcome{}, internalError(err, "commit late completion evidence")
		}
		return CompletionOutcome{}, protocolError(contract.ErrorLeaseExpired, "attempt lease has expired")
	}
	if err := validateAttemptAuthority(identityNodeID, jobID, attemptID, request.FencingToken, attempt); err != nil {
		return CompletionOutcome{}, err
	}
	if leaseExpired {
		if err := expireAttempt(ctx, tx, attempt, now, s.restartJitter); err != nil {
			return CompletionOutcome{}, err
		}
		if err := write.commit(); err != nil {
			return CompletionOutcome{}, internalError(err, "commit completion lease expiry")
		}
		return CompletionOutcome{}, protocolError(contract.ErrorLeaseExpired, "attempt lease has expired")
	}
	if attempt.state != contract.AttemptClaimed && attempt.state != contract.AttemptRunning && attempt.state != contract.AttemptAwaitingInput {
		return CompletionOutcome{}, protocolError(contract.ErrorConflict, "attempt is terminal")
	}

	jobBeforeCompletion, err := getJobByID(ctx, tx, jobID, now)
	if err != nil {
		return CompletionOutcome{}, internalError(err, "read completing job policy")
	}
	runtimeResourceFailure := terminalResourceFailure(jobBeforeCompletion, request.Result, attempt.nodeID)
	if runtimeResourceFailure != nil {
		lastFailureJSON, err = json.Marshal(runtimeResourceFailure)
		if err != nil {
			return CompletionOutcome{}, internalError(err, "encode runtime resource failure")
		}
	}
	finalJobState, finalAttemptState := completionStates(request.Result)
	if canceled {
		finalJobState = contract.JobFailed
	}
	var interruptionReason InterruptionReason
	if !canceled {
		interruptionReason, err = classifyOneshotInterruption(ctx, tx, attempt, request)
		if err != nil {
			return CompletionOutcome{}, err
		}
	}
	if !canceled && interruptionReason != "" {
		finalAttemptState = contract.AttemptInterrupted
		finalJobState, err = recoverOneshot(ctx, tx, attempt, interruptionReason, now, s.restartJitter)
		if err != nil {
			return CompletionOutcome{}, err
		}
	}
	var servicePolicy *serviceCompletionPolicy
	if jobBeforeCompletion.ServiceJob != nil {
		directive, err := readAttemptDirective(ctx, tx, jobID, attemptID)
		if err != nil {
			return CompletionOutcome{}, err
		}
		policy := s.classifyServiceCompletion(jobBeforeCompletion, request, resultJSON, lastFailureJSON, now, attempt.startedNS.Valid, directive == AttemptDirectiveRestart)
		servicePolicy = &policy
		finalJobState = policy.jobState
		finalAttemptState = policy.attemptState
	}
	prestartRequeue := !canceled && attempt.spec.Kind == contract.JobKindOCI && jobBeforeCompletion.ServiceJob == nil &&
		attempt.state == contract.AttemptClaimed && request.Result.SpawnError != nil &&
		request.Result.SpawnError.Code == contract.SpawnFailureRuntimeUnavailable
	if prestartRequeue {
		var retryCount int
		var deadlineNS sql.NullInt64
		if err := tx.QueryRowContext(ctx, `SELECT prestart_retry_count, prestart_budget_deadline_ns FROM jobs WHERE job_id=?`, jobID).
			Scan(&retryCount, &deadlineNS); err != nil {
			return CompletionOutcome{}, internalError(err, "read pre-start retry budget")
		}
		retryCount++
		delay := prestartRetryDelay(retryCount, s.restartJitter)
		if deadlineNS.Valid && now.Add(delay).Before(time.Unix(0, deadlineNS.Int64)) {
			finalJobState = contract.JobQueued
			nextRetryNS := now.Add(delay).UnixNano()
			if _, err := tx.ExecContext(ctx, `UPDATE jobs SET prestart_retry_count=?, prestart_next_retry_at_ns=? WHERE job_id=?`, retryCount, nextRetryNS, jobID); err != nil {
				return CompletionOutcome{}, internalError(err, "persist pre-start retry backoff")
			}
		} else if _, err := tx.ExecContext(ctx, `UPDATE jobs SET prestart_retry_count=?, prestart_next_retry_at_ns=NULL,
			prestart_terminal_reason=? WHERE job_id=?`, retryCount,
			"pre-start infrastructure budget exhausted after runtime loss", jobID); err != nil {
			return CompletionOutcome{}, internalError(err, "persist exhausted pre-start retry budget")
		}
	}
	// Successful completion passes through running inside the same transaction
	// so it respects the M0 state table without exposing an extra protocol verb.
	if finalAttemptState == contract.AttemptSucceeded && attempt.state == contract.AttemptClaimed && attempt.spec.Kind != contract.JobKindOCI {
		if _, err := tx.ExecContext(ctx, "UPDATE attempts SET state=? WHERE attempt_id=?", contract.AttemptRunning, attemptID); err != nil {
			return CompletionOutcome{}, internalError(err, "acknowledge attempt execution")
		}
		if err := promoteExecution(ctx, tx, attemptID, now); err != nil {
			return CompletionOutcome{}, internalError(err, "acknowledge job execution")
		}
	}
	// The initiator is kept with the result: it is the only durable fact that
	// tells a payload's own exit from one it gave because it was asked to end.
	_, err = tx.ExecContext(ctx, `UPDATE attempts SET state=?, completion_key=?, completion_hash=?, result_json=?, termination_initiator=?, interruption_reason=?, updated_ns=? WHERE attempt_id=?`,
		finalAttemptState, request.IdempotencyKey, completionHash, resultJSON, string(request.TerminationInitiator), string(interruptionReason), now.UnixNano(), attemptID)
	if err != nil {
		return CompletionOutcome{}, internalError(err, "complete attempt")
	}
	if (finalAttemptState == contract.AttemptInterrupted && finalJobState == contract.JobQueued) ||
		(prestartRequeue && finalJobState == contract.JobQueued) ||
		(jobBeforeCompletion.ComputerID != "" && servicePolicy != nil && finalJobState == contract.JobStopped &&
			validRuntimeQuiescenceEvidence(request.RuntimeQuiescenceEvidence)) {
		// Accepted pre-start requeue and positive Computer quiescence bind the
		// completed Attempt explicitly for replay, without a runtime owner.
		if err := detachAttempt(ctx, tx, jobID, attemptID, detachCompletion); err != nil {
			return CompletionOutcome{}, internalError(err, "detach completed attempt")
		}
	}
	_, err = tx.ExecContext(ctx, "UPDATE jobs SET state=?, updated_ns=? WHERE job_id=?", finalJobState, now.UnixNano(), jobID)
	if err != nil {
		return CompletionOutcome{}, internalError(err, "complete job")
	}
	if servicePolicy != nil {
		if _, err := tx.ExecContext(ctx, `UPDATE service_jobs
			SET restart_streak=?, lifetime_restart_count=?, next_restart_at=?, policy_stop_json=?,
				last_failure=CASE WHEN ? THEN ? ELSE last_failure END,
				healthy_since_ns=NULL, published_attempt_id=NULL
			WHERE job_id=?`, servicePolicy.restartStreak, servicePolicy.lifetimeRestartCount,
			servicePolicy.nextRestartNS, servicePolicy.policyStop, servicePolicy.updateLastFailure, servicePolicy.lastFailure, jobID); err != nil {
			return CompletionOutcome{}, internalError(err, "apply service completion policy")
		}
	}
	if request.Result.SpawnError != nil && request.Result.SpawnError.Code == contract.SpawnFailurePublishedPortOccupied {
		if err := recordPublishedPortOccupied(ctx, tx, jobID, attempt.nodeID, *request.Result.SpawnError); err != nil {
			return CompletionOutcome{}, err
		}
	}
	if request.Result.SpawnError != nil && (request.Result.SpawnError.Code == contract.SpawnFailureInsufficientMemory ||
		request.Result.SpawnError.Code == contract.SpawnFailureInsufficientDisk) {
		failure := *request.Result.SpawnError
		failure.NodeID = attempt.nodeID
		lastFailure, marshalErr := json.Marshal(failure)
		if marshalErr != nil {
			return CompletionOutcome{}, internalError(marshalErr, "encode insufficient resource failure")
		}
		if _, updateErr := tx.ExecContext(ctx, `UPDATE service_jobs SET last_failure=?, next_restart_at=NULL WHERE job_id=?`, lastFailure, jobID); updateErr != nil {
			return CompletionOutcome{}, internalError(updateErr, "record insufficient resource failure")
		}
	}
	if runtimeResourceFailure != nil {
		if _, updateErr := tx.ExecContext(ctx, `UPDATE service_jobs SET last_failure=?, next_restart_at=NULL WHERE job_id=?`, lastFailureJSON, jobID); updateErr != nil {
			return CompletionOutcome{}, internalError(updateErr, "record runtime resource failure")
		}
	}
	if _, err := s.pruneServiceAttemptSummaries(ctx, tx, jobID, now); err != nil {
		return CompletionOutcome{}, err
	}
	job, err := getJobByID(ctx, tx, jobID, now)
	if err != nil {
		return CompletionOutcome{}, internalError(err, "read completed job")
	}
	computerID, err := computerForJob(ctx, tx, jobID)
	if err != nil {
		return CompletionOutcome{}, err
	}
	var owedRevocationID int64
	if computerID != "" {
		owedRevocationID, err = recordOwedComputerRevocation(ctx, tx, owedRevocationRecord{
			computerID: computerID, hostNodeID: attempt.nodeID,
			verb: ComputerRevocationVerbAttemptCompletion, reason: "attempt_terminal", attemptID: attemptID,
		}, now)
		if err != nil {
			return CompletionOutcome{}, err
		}
		// Ordinary sweeps permit bounded cgroup retention. Only the exact
		// strict Computer proof may release Seat memory at completion.
		if request.RuntimeQuiescenceEvidence == RuntimeQuiescenceComputerAttemptAbsent {
			if err := cleanComputerSeatAttempt(ctx, tx, computerID, attemptID, now); err != nil {
				return CompletionOutcome{}, err
			}
			if err := releaseAbsentComputerAttemptRoom(ctx, tx, computerID, attemptID); err != nil {
				return CompletionOutcome{}, err
			}
		}
	}
	if err := write.commit(); err != nil {
		return CompletionOutcome{}, internalError(err, "commit completion")
	}
	return CompletionOutcome{Job: job, ComputerID: computerID, owedRevocationID: owedRevocationID}, nil
}

// computerForJob returns the Computer jobID was projected for, current or
// superseded, or "" for an ordinary job.
func computerForJob(ctx context.Context, q queryer, jobID string) (string, error) {
	var computerID string
	err := q.QueryRowContext(ctx, `SELECT computer_id FROM computer_job_projections WHERE job_id=?`, jobID).Scan(&computerID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", internalError(err, "read the Computer a completion ends")
	}
	return computerID, nil
}

func recordPublishedPortOccupied(
	ctx context.Context,
	tx *sql.Tx,
	jobID, nodeID string,
	failure contract.SpawnFailure,
) error {
	var port sql.NullInt64
	err := tx.QueryRowContext(ctx, "SELECT published_port FROM service_jobs WHERE job_id=?", jobID).Scan(&port)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return internalError(err, "read occupied service port")
	}
	// published_port NULL means exclusively "this service has no published
	// surface" (§6.4), so published_port_occupied can never apply to it.
	if !port.Valid {
		return nil
	}
	lastFailure, err := json.Marshal(struct {
		Code          contract.SpawnFailureCode `json:"code"`
		Message       string                    `json:"message"`
		NodeID        string                    `json:"node_id"`
		PublishedPort int                       `json:"published_port"`
	}{
		Code: failure.Code, Message: failure.Message, NodeID: nodeID, PublishedPort: int(port.Int64),
	})
	if err != nil {
		return internalError(err, "encode occupied service port failure")
	}
	if _, err := tx.ExecContext(ctx, `UPDATE service_jobs
		SET last_failure=?, next_restart_at=NULL WHERE job_id=?`, lastFailure, jobID); err != nil {
		return internalError(err, "record occupied service port failure")
	}
	return nil
}

type attemptAuthority struct {
	retiringSessionAuthorized  bool
	attemptID                  string
	jobID                      string
	nodeID                     string
	identityNodeID             string
	bootSessionID              string
	currentBootSessionID       string
	authorityGeneration        int64
	currentAuthorityGeneration int64
	state                      contract.AttemptState
	fencingToken               string
	leaseExpires               time.Time
	leaseBootID                string
	leaseDeadlineNS            int64
	updatedAt                  time.Time
	currentAttempt             sql.NullString
	completionReplayAttempt    sql.NullString
	completionKey              sql.NullString
	completionHash             sql.NullString
	spec                       contract.JobSpec
	imageObservationJSON       []byte
	imageObservationHash       sql.NullString
	jobImageResolutionHash     sql.NullString
	startedNS                  sql.NullInt64
}

func readAttemptAuthority(ctx context.Context, q queryer, attemptID string) (attemptAuthority, error) {
	var a attemptAuthority
	var leaseNS, updatedNS int64
	var specJSON []byte
	err := q.QueryRowContext(ctx, `
	SELECT a.attempt_id, a.job_id, a.node_id, n.identity_node_id, a.boot_session_id, n.boot_session_id,
	       a.authority_generation, n.authority_generation, a.state, a.fencing_token,
	       a.lease_expires_ns, a.lease_boot_id, a.lease_deadline_ns, a.updated_ns, j.current_attempt_id, j.completion_replay_attempt_id,
	       a.completion_key, a.completion_hash,
	       j.spec_json, a.image_observation_json, a.image_observation_hash,
	       j.image_resolution_hash, a.started_ns, `+retiringAttemptAuthoritySQL+`
FROM attempts a
JOIN jobs j ON j.job_id=a.job_id
JOIN nodes n ON n.node_id=a.node_id
	WHERE a.attempt_id=?`, attemptID).Scan(&a.attemptID, &a.jobID, &a.nodeID, &a.identityNodeID,
		&a.bootSessionID, &a.currentBootSessionID, &a.authorityGeneration, &a.currentAuthorityGeneration,
		&a.state, &a.fencingToken, &leaseNS, &a.leaseBootID, &a.leaseDeadlineNS, &updatedNS, &a.currentAttempt, &a.completionReplayAttempt,
		&a.completionKey, &a.completionHash,
		&specJSON, &a.imageObservationJSON, &a.imageObservationHash,
		&a.jobImageResolutionHash, &a.startedNS, &a.retiringSessionAuthorized)
	if errors.Is(err, sql.ErrNoRows) {
		return attemptAuthority{}, protocolError(contract.ErrorAttemptNotFound, "attempt %q was not found", attemptID)
	}
	if err != nil {
		return attemptAuthority{}, internalError(err, "read attempt authority")
	}
	a.leaseExpires = time.Unix(0, leaseNS).UTC()
	a.updatedAt = time.Unix(0, updatedNS).UTC()
	if err := json.Unmarshal(specJSON, &a.spec); err != nil {
		return attemptAuthority{}, internalError(err, "decode attempt job specification")
	}
	return a, nil
}

func validateAttemptEvidence(identityNodeID, jobID, attemptID, fencingToken string, a attemptAuthority) error {
	if a.identityNodeID != identityNodeID {
		return protocolError(contract.ErrorAttemptNotOwned, "authenticated node does not own this attempt")
	}
	if a.jobID != jobID || a.attemptID != attemptID {
		return protocolError(contract.ErrorAttemptMismatch, "attempt does not match the request path")
	}
	if a.fencingToken != fencingToken {
		return protocolError(contract.ErrorStaleFence, "fencing token is stale")
	}
	return nil
}

func validateOCICompletionPhase(attempt attemptAuthority, result ProcessResult) error {
	if attempt.spec.Kind != contract.JobKindOCI {
		return nil
	}
	if !attempt.startedNS.Valid {
		if result.SpawnError == nil || result.OOM || result.DiskExhausted || result.LogEvidenceIncomplete || result.StoppedProcesses != nil {
			return protocolError(contract.ErrorConflict, "pre-Started OCI completion requires a sole spawn_error without additive runtime evidence")
		}
		return nil
	}
	if result.SpawnError != nil {
		return protocolError(contract.ErrorConflict, "post-Started OCI completion cannot report spawn_error")
	}
	return nil
}

func terminalResourceFailure(job Job, result ProcessResult, nodeID string) *contract.SpawnFailure {
	if job.Spec.Kind != contract.JobKindOCI || job.Spec.Execution.OCI == nil || job.Spec.Execution.OCI.Computer == nil {
		return nil
	}
	if result.OOM {
		requested := int64(0)
		if job.Spec.Execution.OCI.Limits != nil && job.Spec.Execution.OCI.Limits.MemoryBytes != nil {
			requested = *job.Spec.Execution.OCI.Limits.MemoryBytes
		}
		if requested > 0 {
			return &contract.SpawnFailure{Code: contract.SpawnFailureInsufficientMemory, Message: "workload exceeded its enforced memory cap", NodeID: nodeID, RequestedBytes: requested, ObservedAvailableBytes: 0}
		}
	}
	if result.DiskExhausted && job.Spec.Execution.OCI.Computer.DiskBytes > 0 {
		return &contract.SpawnFailure{Code: contract.SpawnFailureInsufficientDisk, Message: "Computer exhausted its isolated disk budget", NodeID: nodeID, RequestedBytes: job.Spec.Execution.OCI.Computer.DiskBytes, ObservedAvailableBytes: 0}
	}
	return nil
}

// expireAttempt settles a lease expiry and, for a Computer whose host VM the
// owner turned off, ends that Attempt's Seats (#1671).
func expireAttempt(ctx context.Context, tx *sql.Tx, attempt attemptAuthority, now time.Time, jitter func(time.Duration) time.Duration) error {
	changed, err := expireAttemptLease(ctx, tx, attempt, now, jitter)
	if err != nil || !changed {
		return err
	}
	if err := endHostVMOffSeats(ctx, tx, attempt.nodeID, attempt.jobID, attempt.attemptID, now); err != nil {
		return internalError(err, "end Seats of a host VM turned off")
	}
	return nil
}

// expireAttemptLease settles only the lease and Job state. Callers that can
// never hold a Computer Attempt use it directly and so reach no Seat SQL.
func expireAttemptLease(ctx context.Context, tx *sql.Tx, attempt attemptAuthority, now time.Time, jitter func(time.Duration) time.Duration) (bool, error) {
	result, err := invalidateAttempts(ctx, tx, attempt.attemptID, invalidateLeaseSettlement, now)
	if err != nil {
		return false, internalError(err, "mark attempt lost")
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return false, internalError(err, "read attempt expiry result")
	}
	if changed > 0 {
		var jobState contract.JobState
		var desiredState sql.NullString
		var leaseLossCount sql.NullInt64
		err := tx.QueryRowContext(ctx, `SELECT jobs.state, service_jobs.desired_state, service_jobs.lease_loss_count
			FROM jobs LEFT JOIN service_jobs ON service_jobs.job_id=jobs.job_id
			WHERE jobs.job_id=? AND jobs.current_attempt_id=?`, attempt.jobID, attempt.attemptID).
			Scan(&jobState, &desiredState, &leaseLossCount)
		if errors.Is(err, sql.ErrNoRows) {
			return true, nil
		}
		if err != nil {
			return false, internalError(err, "read job after lease expiry")
		}

		canceled, _, err := cancellationDeadline(ctx, tx, attempt.jobID)
		if err != nil {
			return false, err
		}
		nextState := contract.JobFailed
		if !canceled && desiredState.Valid && contract.ServiceDesiredState(desiredState.String) == contract.ServiceDesiredRunning &&
			(jobState == contract.JobClaimed || jobState == contract.JobRunning) {
			directive, err := readAttemptDirective(ctx, tx, attempt.jobID, attempt.attemptID)
			if err != nil {
				return false, err
			}
			// Running alone is not start evidence for process attempts: renewal
			// and logs retain their legacy promotion without setting started_ns.
			if attempt.spec.Restart != contract.RestartNever || !attempt.startedNS.Valid || directive == AttemptDirectiveRestart {
				nextState = contract.JobQueued
			}
		}
		if !canceled && attempt.spec.Restartable && !desiredState.Valid {
			nextState, err = recoverOneshot(ctx, tx, attempt, InterruptionLeaseExpired, now, jitter)
			if err != nil {
				return false, err
			}
			if _, err := tx.ExecContext(ctx, "UPDATE attempts SET interruption_reason=? WHERE attempt_id=?", InterruptionLeaseExpired, attempt.attemptID); err != nil {
				return false, internalError(err, "record lost one-shot interruption")
			}
		}
		if _, err := tx.ExecContext(ctx, `UPDATE jobs SET state=?, updated_ns=?
			WHERE job_id=? AND current_attempt_id=?`, nextState, now.UnixNano(), attempt.jobID, attempt.attemptID); err != nil {
			return false, internalError(err, "transition job after lease expiry")
		}
		if attempt.spec.Restartable && nextState == contract.JobQueued {
			if err := detachAttempt(ctx, tx, attempt.jobID, "", detachOneshotRecovery); err != nil {
				return false, internalError(err, "detach lost restartable attempt")
			}
		}
		if desiredState.Valid {
			// Lease loss proves that execution authority ended, not that the
			// service process failed. Preserve failure/restart facts while giving
			// lease churn its own durable count and bounded infrastructure backoff.
			var nextRestartNS *int64
			if nextState == contract.JobQueued {
				value := now.Add(prestartRetryDelay(int(leaseLossCount.Int64)+1, jitter)).UnixNano()
				nextRestartNS = &value
			}
			if _, err := tx.ExecContext(ctx, `UPDATE service_jobs
				SET lease_loss_count=lease_loss_count+1, next_restart_at=?,
					healthy_since_ns=NULL, published_attempt_id=NULL
				WHERE job_id=?`, nextRestartNS, attempt.jobID); err != nil {
				return false, internalError(err, "clear service authority after lease expiry")
			}
		}
	}
	return changed > 0, nil
}

func validateJobSpec(spec *contract.JobSpec) error {
	if err := contract.ValidateJobSpec(spec); err != nil {
		return protocolError(errorCode(err), "%v", err)
	}
	return nil
}

func validateProcessResult(result ProcessResult) error {
	if result.StoppedProcesses != nil {
		if len(*result.StoppedProcesses) == 0 {
			return protocolError(contract.ErrorInvalidRequest, "stopped_processes must be omitted when empty")
		}
		for _, process := range *result.StoppedProcesses {
			if process.PID <= 1 || process.Name == "" || process.CWD == "" {
				return protocolError(contract.ErrorInvalidRequest, "stopped_processes requires a pid greater than one, name, and cwd")
			}
		}
	}
	if result.LimitReached != "" && result.LimitReached != contract.LimitReachedMaxRuntime && result.LimitReached != contract.LimitReachedIdleTimeout {
		return protocolError(contract.ErrorInvalidRequest, "limit_reached must be max_runtime or idle_timeout")
	}
	if result.LimitReached != "" && result.SpawnError != nil {
		return protocolError(contract.ErrorInvalidRequest, "limit_reached cannot accompany spawn_error")
	}
	set := 0
	if result.SpawnError != nil {
		set++
		if result.SpawnError.Code == "" || strings.TrimSpace(result.SpawnError.Message) == "" {
			return protocolError(contract.ErrorInvalidRequest, "spawn_error code and message are required")
		}
		resourceFailure := result.SpawnError.Code == contract.SpawnFailureInsufficientMemory || result.SpawnError.Code == contract.SpawnFailureInsufficientDisk
		if resourceFailure && (result.SpawnError.RequestedBytes <= 0 || result.SpawnError.ObservedAvailableBytes < 0 || result.SpawnError.NodeID != "") {
			return protocolError(contract.ErrorInvalidRequest, "insufficient resource failures require positive requested_bytes, non-negative observed_available_bytes, and no caller-supplied node_id")
		}
		if !resourceFailure && (result.SpawnError.RequestedBytes != 0 || result.SpawnError.ObservedAvailableBytes != 0 || result.SpawnError.NodeID != "") {
			return protocolError(contract.ErrorInvalidRequest, "resource facts are valid only for insufficient_memory or insufficient_disk")
		}
	}
	if result.RuntimeFailure != nil {
		set++
		if result.RuntimeFailure.Code == "" || strings.TrimSpace(result.RuntimeFailure.Message) == "" {
			return protocolError(contract.ErrorInvalidRequest, "runtime_failure code and message are required")
		}
	}
	if result.OutputError != "" {
		set++
	}
	if result.ExitCode != nil {
		set++
	}
	if result.Signal != "" {
		set++
		if !validTerminationCause(result.TerminationCause) {
			return protocolError(contract.ErrorInvalidRequest, "signal result requires a valid termination_cause")
		}
	} else if result.TerminationCause != "" {
		return protocolError(contract.ErrorInvalidRequest, "termination_cause requires signal")
	}
	if set != 1 {
		return protocolError(contract.ErrorInvalidRequest, "result must contain exactly one of spawn_error, runtime_failure, output_error, exit_code, or signal")
	}
	return nil
}

// validateTerminationInitiator keeps the completion's initiator coherent with
// its result. It names who asked for an exit-code termination; a signal names
// its own initiator in termination_cause, and a spontaneous exit names none.
func validateTerminationInitiator(request CompletionRequest) error {
	switch request.TerminationInitiator {
	case "":
		return nil
	case contract.TerminationCauseAgent, contract.TerminationCauseGuardian:
	default:
		return protocolError(contract.ErrorInvalidRequest, "termination_initiator must be agent or guardian")
	}
	if request.Result.ExitCode == nil {
		return protocolError(contract.ErrorInvalidRequest, "termination_initiator accompanies only an exit_code result; a signal names its initiator in termination_cause")
	}
	return nil
}

func validTerminationCause(cause contract.TerminationCause) bool {
	switch cause {
	case contract.TerminationCauseSpontaneous, contract.TerminationCauseAgent, contract.TerminationCauseGuardian:
		return true
	default:
		return false
	}
}

func validSHA256(value string) bool {
	if len(value) != 64 {
		return false
	}
	for _, r := range value {
		if r < '0' || r > '9' {
			if r < 'a' || r > 'f' {
				return false
			}
		}
	}
	return true
}

func completionStates(result ProcessResult) (contract.JobState, contract.AttemptState) {
	if result.LimitReached == "" && result.ExitCode != nil && *result.ExitCode == 0 {
		return contract.JobSucceeded, contract.AttemptSucceeded
	}
	return contract.JobFailed, contract.AttemptFailed
}

type queryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func getJobByDispatchKey(ctx context.Context, q queryer, dispatchKey string, now time.Time) (Job, string, error) {
	var job Job
	var specJSON []byte
	var currentAttempt sql.NullString
	var createdNS, updatedNS int64
	var requestHash string
	var failureReason sql.NullString
	var secretsScrubbedNS sql.NullInt64
	var serviceColumns serviceJobColumns
	var spawnColumns jobSpawnColumns
	err := q.QueryRowContext(ctx, `SELECT jobs.job_id,
COALESCE((SELECT computer_id FROM computer_job_projections WHERE job_id=jobs.job_id AND current=1), ''),
COALESCE((SELECT node_id FROM attempts WHERE attempt_id=jobs.current_attempt_id), ''),
state, jobs.outcome, spec_json, current_attempt_id, created_ns, updated_ns, request_hash, prestart_terminal_reason, secrets_scrubbed_ns,
service_jobs.desired_state, service_jobs.bound_node_id, service_jobs.restart_streak,
service_jobs.lifetime_restart_count, service_jobs.lease_loss_count, service_jobs.next_restart_at, service_jobs.published_port,
service_jobs.last_failure, service_jobs.healthy_since_ns, service_jobs.published_attempt_id,
CASE
	WHEN service_jobs.published_port IS NULL THEN NULL
	WHEN service_jobs.published_attempt_id=jobs.current_attempt_id
		AND jobs.state IN ('claimed', 'running')
		AND EXISTS (
			SELECT 1 FROM attempts publication_attempt
			JOIN nodes publication_node ON publication_node.node_id=publication_attempt.node_id
			WHERE publication_attempt.attempt_id=service_jobs.published_attempt_id
				AND publication_attempt.job_id=jobs.job_id
				AND publication_attempt.node_id=service_jobs.bound_node_id
				AND publication_attempt.state IN ('claimed', 'running', 'awaiting-input')
				AND `+attemptLeaseLiveSQL("publication_attempt", "@lease_boot_id", "@lease_boot_ns", "@now_ns")+`
				AND publication_attempt.boot_session_id=publication_node.boot_session_id
				AND publication_attempt.authority_generation=publication_node.authority_generation
		)
	THEN 1 ELSE 0
END,
service_jobs.policy_stop_json,
jobs.parent_job_id, jobs.parent_attempt_id, jobs.originating_submitter, jobs.spawn_depth
FROM jobs LEFT JOIN service_jobs ON service_jobs.job_id=jobs.job_id
WHERE jobs.dispatch_key=@dispatch_key`, append(attemptLeaseArguments(ctx, now), sql.Named("dispatch_key", dispatchKey))...).Scan(append(append([]any{
		&job.JobID, &job.ComputerID, &job.NodeID, &job.State, &job.Outcome, &specJSON, &currentAttempt, &createdNS, &updatedNS, &requestHash, &failureReason,
		&secretsScrubbedNS,
	}, serviceColumns.scanDestinations()...), spawnColumns.scanDestinations()...)...)
	if err != nil {
		return Job{}, "", err
	}
	if err := populateJob(&job, specJSON, currentAttempt, createdNS, updatedNS, serviceColumns, spawnColumns); err != nil {
		return Job{}, "", err
	}
	if err := populateOneshotRestart(ctx, q, &job); err != nil {
		return Job{}, "", err
	}
	if failureReason.Valid {
		job.FailureReason = failureReason.String
	}
	if secretsScrubbedNS.Valid {
		scrubbedAt := time.Unix(0, secretsScrubbedNS.Int64).UTC()
		job.SecretsScrubbedAt = &scrubbedAt
	}
	if removal, removalErr := readServiceRemoval(ctx, q, job.JobID); removalErr == nil {
		applyServiceRemoval(&job, removal)
	} else if !errors.Is(removalErr, sql.ErrNoRows) {
		return Job{}, "", removalErr
	}
	return job, requestHash, nil
}

func getJobByID(ctx context.Context, q queryer, jobID string, now time.Time) (Job, error) {
	var job Job
	var specJSON []byte
	var currentAttempt sql.NullString
	var createdNS, updatedNS int64
	var failureReason sql.NullString
	var secretsScrubbedNS sql.NullInt64
	var serviceColumns serviceJobColumns
	var spawnColumns jobSpawnColumns
	err := q.QueryRowContext(ctx, `SELECT jobs.job_id,
COALESCE((SELECT computer_id FROM computer_job_projections WHERE job_id=jobs.job_id AND current=1), ''),
COALESCE((SELECT node_id FROM attempts WHERE attempt_id=jobs.current_attempt_id), ''),
state, jobs.outcome, spec_json, current_attempt_id, created_ns, updated_ns, prestart_terminal_reason, secrets_scrubbed_ns,
service_jobs.desired_state, service_jobs.bound_node_id, service_jobs.restart_streak,
service_jobs.lifetime_restart_count, service_jobs.lease_loss_count, service_jobs.next_restart_at, service_jobs.published_port,
service_jobs.last_failure, service_jobs.healthy_since_ns, service_jobs.published_attempt_id,
CASE
	WHEN service_jobs.published_port IS NULL THEN NULL
	WHEN service_jobs.published_attempt_id=jobs.current_attempt_id
		AND jobs.state IN ('claimed', 'running')
		AND EXISTS (
			SELECT 1 FROM attempts publication_attempt
			JOIN nodes publication_node ON publication_node.node_id=publication_attempt.node_id
			WHERE publication_attempt.attempt_id=service_jobs.published_attempt_id
				AND publication_attempt.job_id=jobs.job_id
				AND publication_attempt.node_id=service_jobs.bound_node_id
				AND publication_attempt.state IN ('claimed', 'running', 'awaiting-input')
				AND `+attemptLeaseLiveSQL("publication_attempt", "@lease_boot_id", "@lease_boot_ns", "@now_ns")+`
				AND publication_attempt.boot_session_id=publication_node.boot_session_id
				AND publication_attempt.authority_generation=publication_node.authority_generation
		)
	THEN 1 ELSE 0
END,
service_jobs.policy_stop_json,
jobs.parent_job_id, jobs.parent_attempt_id, jobs.originating_submitter, jobs.spawn_depth
FROM jobs LEFT JOIN service_jobs ON service_jobs.job_id=jobs.job_id
WHERE jobs.job_id=@job_id`, append(attemptLeaseArguments(ctx, now), sql.Named("job_id", jobID))...).Scan(append(append([]any{
		&job.JobID, &job.ComputerID, &job.NodeID, &job.State, &job.Outcome, &specJSON, &currentAttempt, &createdNS, &updatedNS, &failureReason,
		&secretsScrubbedNS,
	}, serviceColumns.scanDestinations()...), spawnColumns.scanDestinations()...)...)
	if err != nil {
		return Job{}, err
	}
	if err := populateJob(&job, specJSON, currentAttempt, createdNS, updatedNS, serviceColumns, spawnColumns); err != nil {
		return Job{}, err
	}
	if err := populateOneshotRestart(ctx, q, &job); err != nil {
		return Job{}, err
	}
	if failureReason.Valid {
		job.FailureReason = failureReason.String
	}
	if secretsScrubbedNS.Valid {
		scrubbedAt := time.Unix(0, secretsScrubbedNS.Int64).UTC()
		job.SecretsScrubbedAt = &scrubbedAt
	}
	if removal, removalErr := readServiceRemoval(ctx, q, job.JobID); removalErr == nil {
		applyServiceRemoval(&job, removal)
	} else if !errors.Is(removalErr, sql.ErrNoRows) {
		return Job{}, removalErr
	}
	observeRead(ctx, "job")
	return job, nil
}

func populateJob(job *Job, specJSON []byte, currentAttempt sql.NullString, createdNS, updatedNS int64,
	serviceColumns serviceJobColumns, spawnColumns jobSpawnColumns) error {
	if err := json.Unmarshal(specJSON, &job.Spec); err != nil {
		return err
	}
	if currentAttempt.Valid {
		job.CurrentAttemptID = currentAttempt.String
	}
	job.CreatedAt = time.Unix(0, createdNS).UTC()
	job.UpdatedAt = time.Unix(0, updatedNS).UTC()
	service, err := serviceColumns.projection()
	if err != nil {
		return err
	}
	job.ServiceJob = service
	spawnColumns.apply(job)
	return nil
}

type nodeQueryer interface {
	queryer
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func getNode(ctx context.Context, q nodeQueryer, nodeID string) (Node, error) {
	return getNodeProjection(ctx, q, nodeID, false)
}

func getNodeProjection(ctx context.Context, q nodeQueryer, nodeID string, diagnostic bool) (Node, error) {
	var node Node
	var capabilitiesJSON, missingCapabilitiesJSON, conditionData []byte
	var heartbeatNS, capabilityObservedNS int64
	var intentUpdatedNS sql.NullInt64
	err := q.QueryRowContext(ctx, `SELECT node_id, boot_session_id, connect_host, root_instance_id, os, architecture, agent_version, capabilities_json,
	capability_revision, capability_observed_ns, missing_capabilities_json, capability_reason_code, state, max_oneshot_slots, max_service_slots,
	authority_generation, claims_enabled, automatically_admitted, intent_revision, intent_reason, intent_updated_at, intent_actor, last_heartbeat_ns, heartbeat_sleep_ns, last_condition_json,
    COALESCE((SELECT generation_id FROM node_generations WHERE node_generations.node_id=nodes.node_id AND role='primary'), '')
	FROM nodes WHERE node_id=?`, nodeID).Scan(&node.NodeID, &node.BootSessionID, &node.ConnectHost, &node.RootInstanceID, &node.OS, &node.Architecture,
		&node.AgentVersion, &capabilitiesJSON, &node.CapabilityRevision, &capabilityObservedNS, &missingCapabilitiesJSON,
		&node.CapabilityReasonCode, &node.State, &node.MaxOneshotSlots, &node.MaxServiceSlots,
		&node.AuthorityGeneration, &node.ClaimsEnabled, &node.AutomaticallyAdmitted, &node.IntentRevision, &node.IntentReason, &intentUpdatedNS,
		&node.IntentActor, &heartbeatNS, &node.heartbeatSleep, &conditionData, &node.AgentGenerationID)
	if err != nil {
		return Node{}, err
	}
	if err := json.Unmarshal(capabilitiesJSON, &node.Capabilities); err != nil {
		return Node{}, err
	}
	if err := json.Unmarshal(missingCapabilitiesJSON, &node.MissingCapabilities); err != nil {
		return Node{}, err
	}
	node.CapabilityObservedAt = time.Unix(0, capabilityObservedNS).UTC()
	rows, err := q.QueryContext(ctx, "SELECT tag FROM node_tags WHERE node_id=? ORDER BY tag", nodeID)
	if err != nil {
		return Node{}, err
	}
	for rows.Next() {
		var tag string
		if err := rows.Scan(&tag); err != nil {
			return Node{}, err
		}
		node.AuthoritativeTags = append(node.AuthoritativeTags, tag)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return Node{}, err
	}
	if err := rows.Close(); err != nil {
		return Node{}, err
	}
	if node.AuthoritativeTags == nil {
		node.AuthoritativeTags = []string{}
	}
	node.LastHeartbeatAt = time.Unix(0, heartbeatNS).UTC()
	if intentUpdatedNS.Valid {
		updatedAt := time.Unix(0, intentUpdatedNS.Int64).UTC()
		node.IntentUpdatedAt = &updatedAt
	}
	if err := q.QueryRowContext(ctx, `SELECT
		(SELECT COUNT(*) FROM attempts one_shot_attempt
		 WHERE one_shot_attempt.node_id=?
		   AND one_shot_attempt.state IN (?, ?, ?)
		   AND NOT EXISTS (SELECT 1 FROM service_jobs WHERE service_jobs.job_id=one_shot_attempt.job_id)),
		(SELECT COUNT(*) FROM service_jobs occupied_service
		 JOIN jobs occupied_job ON occupied_job.job_id=occupied_service.job_id
		 WHERE occupied_service.bound_node_id=?
		   AND ((occupied_job.state=? AND occupied_service.desired_state=?)
		        OR occupied_job.state IN (?, ?, ?, ?, ?)))`,
		nodeID, contract.AttemptClaimed, contract.AttemptRunning, contract.AttemptAwaitingInput,
		nodeID, contract.JobQueued, contract.ServiceDesiredRunning, contract.JobClaimed, contract.JobRunning,
		contract.JobStopping, contract.JobRemovalPending, contract.JobAgentCleaned,
	).Scan(&node.OneshotOccupancy, &node.ServiceOccupancy); err != nil {
		return Node{}, err
	}
	if len(conditionData) > 0 {
		if err := json.Unmarshal(conditionData, &node.LastCondition); err != nil {
			return Node{}, err
		}
	}
	node.ActiveAttempts = make([]NodeActiveAttempt, 0)
	attempts, err := q.QueryContext(ctx, `SELECT a.job_id, a.attempt_id, a.boot_session_id, j.spec_json, a.state, a.lease_expires_ns
		FROM attempts a JOIN jobs j ON j.job_id=a.job_id
		WHERE a.node_id=? AND a.state IN (?, ?, ?) ORDER BY a.created_ns, a.attempt_id`, nodeID,
		contract.AttemptClaimed, contract.AttemptRunning, contract.AttemptAwaitingInput)
	if err != nil {
		return Node{}, err
	}
	defer attempts.Close()
	for attempts.Next() {
		var attempt NodeActiveAttempt
		var leaseNS int64
		var specJSON []byte
		if err := attempts.Scan(&attempt.JobID, &attempt.AttemptID, &attempt.BootSessionID, &specJSON, &attempt.State, &leaseNS); err != nil {
			if !diagnostic {
				return Node{}, err
			}
			if iterationErr := attempts.Err(); iterationErr != nil {
				return Node{}, iterationErr
			}
			attempt.ObservationError = fmt.Sprintf("Job %s (Attempt %s): unreadable retained Attempt: %v", attempt.JobID, attempt.AttemptID, err)
			node.ActiveAttempts = append(node.ActiveAttempts, attempt)
			continue
		}
		var spec struct {
			Kind        string `json:"kind"`
			Class       string `json:"class"`
			Restartable bool   `json:"restartable"`
		}
		if err := json.Unmarshal(specJSON, &spec); err != nil {
			if !diagnostic {
				return Node{}, err
			}
			attempt.ObservationError = fmt.Sprintf("Job %s (Attempt %s): unreadable retained Job spec: %v", attempt.JobID, attempt.AttemptID, err)
		} else {
			attempt.Kind, attempt.Class, attempt.Restartable = spec.Kind, spec.Class, spec.Restartable
		}
		attempt.LeaseExpiresAt = time.Unix(0, leaseNS).UTC()
		node.ActiveAttempts = append(node.ActiveAttempts, attempt)
	}
	if err := attempts.Err(); err != nil {
		return Node{}, err
	}
	node.Overcommitted = node.OneshotOccupancy > node.MaxOneshotSlots || node.ServiceOccupancy > node.MaxServiceSlots
	return node, nil
}

func normalizeRegistrationCapabilities(capabilities map[string]bool) map[string]bool {
	normalized := make(map[string]bool, len(capabilities))
	for capability, enabled := range capabilities {
		normalized[capability] = enabled
	}
	if legacyProcess, ok := normalized["process"]; ok {
		if _, canonical := normalized["kind:process"]; !canonical {
			normalized["kind:process"] = legacyProcess
		}
		delete(normalized, "process")
	}
	return normalized
}

func canonicalTime(value time.Time) time.Time { return value.UTC().Round(0) }

func newID(prefix string) string {
	var bytes [16]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		panic(fmt.Sprintf("l1: crypto/rand failed: %v", err))
	}
	return prefix + "_" + hex.EncodeToString(bytes[:])
}

// SetAttemptResult stores the result document one attempt uploaded for its job.
//
// Authorization mirrors the log-append path exactly, because the two carry the
// same kind of thing for the same reason: evidence produced by an attempt,
// pushed by the node that ran it. Attempt evidence rather than live attempt
// authority is the right bar -- a result is uploaded at completion, and an
// attempt whose lease has just expired still produced it.
//
// A retry replaces the row. The result of a job is what its latest attempt
// concluded, not an append-only history of what every attempt thought.
func (s *Store) SetAttemptResult(ctx context.Context, identityNodeID, jobID, attemptID string, request AttemptResultRequest) (AttemptResultResponse, error) {
	if request.FencingToken == "" {
		return AttemptResultResponse{}, protocolError(contract.ErrorInvalidRequest, "fencing_token is required")
	}
	// A row is either the document or the reason there is none. A run that
	// wrote no result at all uploads nothing and has no row; this arm is for a
	// result that exists on the node and could not travel, where a bare 404
	// would tell the reader the wrong thing.
	if (len(request.Document) == 0) == (request.SkipReason == "") {
		return AttemptResultResponse{}, protocolError(contract.ErrorInvalidRequest,
			"exactly one of document or skip_reason is required")
	}
	if request.SkipReason != "" && !contract.ValidResultUploadSkipReason(request.SkipReason) {
		return AttemptResultResponse{}, protocolError(contract.ErrorInvalidRequest,
			"skip_reason %q is not a known reason", string(request.SkipReason))
	}
	if int64(len(request.Document)) > contract.MaxUploadedResultBytes {
		return AttemptResultResponse{}, protocolError(contract.ErrorInvalidRequest,
			"document exceeds %d bytes", contract.MaxUploadedResultBytes)
	}
	// The document is a JSON document by contract, and the ledger checks that
	// rather than trusting it. It still does not look inside: what the object
	// means is the workflow's business, but that it is an object at all is
	// this protocol's, and a reader asking for the run's result must never be
	// handed arbitrary bytes that a node called a result.
	if len(request.Document) > 0 && !json.Valid(request.Document) {
		return AttemptResultResponse{}, protocolError(contract.ErrorInvalidRequest,
			"document is not valid JSON")
	}
	// A skip receipt has no document, and the column is NOT NULL: store an
	// explicit empty blob rather than a nil that reads as a missing value.
	document := request.Document
	if document == nil {
		document = []byte{}
	}
	encoded := ""
	if len(request.Document) > 0 {
		digest := sha256.Sum256(request.Document)
		encoded = hex.EncodeToString(digest[:])
	}
	if request.SHA256 != "" && !strings.EqualFold(request.SHA256, encoded) {
		return AttemptResultResponse{}, protocolError(contract.ErrorInvalidRequest,
			"document does not match its declared sha256")
	}

	write, err := s.beginWriteTransaction(ctx, nil)
	if err != nil {
		return AttemptResultResponse{}, internalError(err, "begin result upload")
	}
	tx := write.tx
	defer write.rollback()
	ctx = write.ctx
	attempt, err := readAttemptAuthority(ctx, tx, attemptID)
	if err != nil {
		return AttemptResultResponse{}, err
	}
	if err := validateAttemptEvidence(identityNodeID, jobID, attemptID, request.FencingToken, attempt); err != nil {
		return AttemptResultResponse{}, err
	}
	// Evidence acceptance is deliberately generous about time -- an attempt
	// whose lease has just lapsed still produced what it produced -- but a
	// result is one row rather than an append, so generosity about time must
	// not become generosity about order. The row belongs to the job's latest
	// attempt, and this check runs inside the same transaction as the write so
	// a retry that starts between them cannot be overwritten by its
	// predecessor's late upload.
	latest, err := latestAttemptID(ctx, tx, jobID)
	if err != nil {
		return AttemptResultResponse{}, err
	}
	if latest != attemptID {
		return AttemptResultResponse{}, protocolError(contract.ErrorSupersededAttempt,
			"attempt %s is not the latest attempt of job %s", attemptID, jobID)
	}
	now := write.at
	if _, err := tx.ExecContext(ctx, `INSERT INTO job_results(job_id, attempt_id, document, sha256, skip_reason, uploaded_ns)
		VALUES(?, ?, ?, ?, ?, ?)
		ON CONFLICT(job_id) DO UPDATE SET attempt_id=excluded.attempt_id, document=excluded.document,
			sha256=excluded.sha256, skip_reason=excluded.skip_reason, uploaded_ns=excluded.uploaded_ns`,
		jobID, attemptID, document, encoded, string(request.SkipReason), now.UnixNano()); err != nil {
		return AttemptResultResponse{}, internalError(err, "store attempt result")
	}
	if err := write.commit(); err != nil {
		return AttemptResultResponse{}, internalError(err, "commit attempt result")
	}
	return AttemptResultResponse{SHA256: encoded, Bytes: len(request.Document),
		SkipReason: request.SkipReason, UploadedAt: now}, nil
}

// latestAttemptID names the attempt that currently speaks for a job. Order is
// creation order, with the attempt ID breaking a tie, so two attempts created
// in the same nanosecond still have exactly one answer.
func latestAttemptID(ctx context.Context, q queryer, jobID string) (string, error) {
	var attemptID string
	err := q.QueryRowContext(ctx,
		`SELECT attempt_id FROM attempts WHERE job_id=? ORDER BY created_ns DESC, attempt_id DESC LIMIT 1`,
		jobID).Scan(&attemptID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", protocolError(contract.ErrorAttemptNotFound, "job %s has no attempts", jobID)
	}
	if err != nil {
		return "", internalError(err, "read latest attempt")
	}
	return attemptID, nil
}

// GetJobResult reads the stored result document. Absence is a typed not-found
// rather than an empty document: "this run uploaded nothing" and "this run's
// result was empty" are different answers.
//
// The row is served only while it belongs to the job's latest attempt. Every
// completion that reaches its upload replaces the row, but a node that crashes
// between completing an attempt and uploading its result leaves the
// predecessor's row in place, and that document is not this run's answer. The
// reader is told there is no result rather than shown an earlier attempt's.
func (s *Store) GetJobResult(ctx context.Context, jobID string) (answer JobResult, err error) {
	err = s.withReadSnapshot(ctx, nil, func(ctx context.Context, reads readModel) error {
		answer, err = reads.result(ctx, jobID)
		return err
	})
	return
}

func (r *databaseReads) result(ctx context.Context, jobID string) (JobResult, error) {
	var result JobResult
	var uploadedNS int64
	var skipReason string
	err := r.q.QueryRowContext(ctx, `SELECT r.job_id, r.attempt_id, r.document, r.sha256, r.skip_reason, r.uploaded_ns
		FROM job_results r WHERE r.job_id=? AND r.attempt_id=(
			SELECT a.attempt_id FROM attempts a WHERE a.job_id=r.job_id
			ORDER BY a.created_ns DESC, a.attempt_id DESC LIMIT 1)`, jobID).
		Scan(&result.JobID, &result.AttemptID, &result.Document, &result.SHA256, &skipReason, &uploadedNS)
	if errors.Is(err, sql.ErrNoRows) {
		return JobResult{}, protocolError(contract.ErrorNotFound, "job %s has no uploaded result from its latest attempt", jobID)
	}
	if err != nil {
		return JobResult{}, internalError(err, "read job result")
	}
	result.SkipReason = contract.ResultUploadSkipReason(skipReason)
	result.UploadedAt = time.Unix(0, uploadedNS).UTC()
	return result, nil
}

// setLogf replaces the store's diagnostic logger; nil silences it. Every write
// commit reads the logger (write-lock timing) while NewServer may replace it,
// so the logger lives in an atomic pointer and changes only here (#1656).
func (s *Store) setLogf(logf func(string, ...any)) {
	s.logSink.Store(&logf)
}

// logf writes one diagnostic line through the current logger, if any.
func (s *Store) logf(format string, args ...any) {
	if sink := s.logSink.Load(); sink != nil && *sink != nil {
		(*sink)(format, args...)
	}
}
