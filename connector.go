package dcpcouchbase

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-dcp"
	"github.com/Trendyol/go-dcp-couchbase/config"
	"github.com/Trendyol/go-dcp-couchbase/couchbase"
	"github.com/Trendyol/go-dcp-couchbase/metric"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	dcpCouchbase "github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/logger"
	md "github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/tracing"
	"github.com/prometheus/client_golang/prometheus"
	"gopkg.in/yaml.v3"
)

const defaultConnectorShutdownDrainTimeout = 15 * time.Second

var (
	envPlaceholderPattern = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

	defaultNoopListenerTrace tracing.ListenerTrace = (&tracing.TracerComponent{}).
					NewListenerTracerComponent(tracing.RequestSpanContext{}).
					InitializeListenerTrace("Listen", nil)
)

// Connector controls the lifecycle of a Couchbase-to-Couchbase DCP connector.
type Connector interface {
	Start()
	Close()
	GetDcpClient() dcpCouchbase.Client
	GetTargetClient() couchbase.TargetClient
	GetMapperProcessLatencyMs() int64
}

// Metric retains the exported legacy mapper latency struct.
type Metric struct {
	MapperProcessLatencyMs int64
}

// shutdownHookCollector lets go-dcp's signal shutdown trigger our bounded drain timer
// before StopPermanently blocks draining in-flight target writes.
type shutdownHookCollector struct {
	prometheus.Collector
	onClose func()
}

func (c *shutdownHookCollector) Close() {
	if c != nil && c.onClose != nil {
		c.onClose()
	}
}

type connector struct {
	dcp                  dcp.Dcp
	config               *config.Config
	mapper               Mapper
	batchMapper          BatchMapper
	mappings             *collectionMappingIndex
	processor            *couchbase.Processor
	targetClient         couchbase.TargetClient
	tracerComponent      atomic.Pointer[tracing.TracerComponent]
	stateMu              sync.Mutex
	shutdownDrainTimeout time.Duration
	drainTimerMu         sync.Mutex
	drainTimer           *time.Timer
	drainTimerOnce       sync.Once
	drainTimerStopped    bool
	closeOnce            sync.Once
	shuttingDown         atomic.Bool
	explicitClose        atomic.Bool
	drainTimedOut        atomic.Bool
	useDefaultMapper     bool
	started              bool
	closing              bool
}

func (c *connector) isFiniteMode() bool {
	return c != nil && c.config != nil && c.config.Dcp.Dcp.Mode == dcpConfig.DcpModeFinite
}

func (c *connector) Start() {
	if c == nil || c.dcp == nil {
		return
	}
	c.stateMu.Lock()
	if c.started || c.closing {
		c.stateMu.Unlock()
		return
	}
	c.started = true
	c.stateMu.Unlock()

	c.tracerComponent.Store(tracing.NewTracerComponent())
	startReturned := false
	defer func() {
		c.markClosing()
		var fatal any
		if c.processor != nil {
			c.processor.MarkShuttingDown()
			c.processor.Close()
			fatal = c.processor.TakeFatalErr()
		}
		c.stopShutdownDrainTimer()
		if startReturned && fatal != nil {
			panic(fatal)
		}
		if startReturned && c.isFiniteMode() && !c.explicitClose.Load() && c.drainTimedOut.Load() {
			panic(errors.New("finite mode shutdown drain timed out before final Couchbase writes completed"))
		}
	}()
	c.dcp.Start()
	startReturned = true
}

func (c *connector) armShutdownDrainTimer() {
	c.drainTimerOnce.Do(func() {
		drainTimeout := c.shutdownDrainTimeout
		if drainTimeout <= 0 {
			drainTimeout = defaultConnectorShutdownDrainTimeout
		}
		if c.isFiniteMode() && !c.explicitClose.Load() &&
			(c.shutdownDrainTimeout <= 0 || c.shutdownDrainTimeout == defaultConnectorShutdownDrainTimeout) &&
			c.config.Couchbase.RequestTimeout > 0 {
			drainTimeout = max(drainTimeout, c.config.Couchbase.RequestTimeout+5*time.Second)
		}
		timer := time.AfterFunc(drainTimeout, func() {
			c.drainTimedOut.Store(true)
			c.processor.Cancel()
		})
		c.drainTimerMu.Lock()
		stopped := c.drainTimerStopped
		if !stopped {
			c.drainTimer = timer
		}
		c.drainTimerMu.Unlock()
		if stopped {
			timer.Stop()
		}
	})
}

func (c *connector) stopShutdownDrainTimer() {
	c.drainTimerMu.Lock()
	c.drainTimerStopped = true
	timer := c.drainTimer
	c.drainTimer = nil
	c.drainTimerMu.Unlock()
	if timer != nil {
		timer.Stop()
	}
}

func (c *connector) markClosing() {
	c.stateMu.Lock()
	c.closing = true
	c.stateMu.Unlock()
}

func (c *connector) beginShutdown() {
	c.shuttingDown.Store(true)
	c.markClosing()
	c.processor.MarkShuttingDown()
	c.armShutdownDrainTimer()
}

func (c *connector) Close() {
	if c == nil {
		return
	}
	c.closeOnce.Do(func() {
		c.explicitClose.Store(true)
		if c.processor != nil {
			c.processor.MarkExplicitClose()
		}
		c.beginShutdown()
		defer c.stopShutdownDrainTimer()

		if c.dcp != nil {
			c.dcp.Close()
		}
		if c.processor != nil {
			c.processor.Close()
		}
	})
}

func (c *connector) GetDcpClient() dcpCouchbase.Client {
	if c == nil || c.dcp == nil {
		return nil
	}
	return c.dcp.GetClient()
}

func (c *connector) GetTargetClient() couchbase.TargetClient {
	if c == nil {
		return nil
	}
	return c.targetClient
}

func (c *connector) GetMapperProcessLatencyMs() int64 {
	if c == nil || c.processor == nil {
		return 0
	}
	return c.processor.GetMapperLatencyMs()
}

func (c *connector) startListenerTrace() (tracing.ListenerTrace, bool) {
	tc := c.tracerComponent.Load()
	if tc == nil || tc.IsNoop() {
		return defaultNoopListenerTrace, false
	}
	ltc := tc.NewListenerTracerComponent(tracing.RequestSpanContext{})
	return ltc.InitializeListenerTrace("Listen", nil), true
}

func (c *connector) mapBatchItem(item *models.BatchItem) (time.Time, []couchbase.CBActionDocument) {
	var e couchbase.Event
	switch item.Kind {
	case models.BatchEventMutation:
		e = couchbase.NewMutateEvent(
			item.Key, item.Value,
			item.CollectionName, item.EventTime, item.Cas, item.VbID, item.Offset.SeqNo, item.RevNo,
		)
	case models.BatchEventExpiration:
		e = couchbase.NewExpireEvent(
			item.Key, item.Value,
			item.CollectionName, item.EventTime, item.Cas, item.VbID, item.Offset.SeqNo, item.RevNo,
		)
	case models.BatchEventDeletion:
		e = couchbase.NewDeleteEvent(
			item.Key, item.Value,
			item.CollectionName, item.EventTime, item.Cas, item.VbID, item.Offset.SeqNo, item.RevNo,
		)
	default:
		return item.EventTime, nil
	}
	e.ScopeName = item.ScopeName
	e.VbUuid = item.Offset.VbUUID

	var actions []couchbase.CBActionDocument
	if c.useDefaultMapper {
		actions = DefaultMapper(couchbase.EventContext{
			TargetClient: c.targetClient,
			Event:        e,
		})
	} else {
		listenerTrace, shouldFinish := c.startListenerTrace()
		if shouldFinish {
			defer listenerTrace.Finish()
		}
		actions = c.mapper(couchbase.EventContext{
			TargetClient:  c.targetClient,
			ListenerTrace: listenerTrace,
			Event:         e,
		})
	}
	c.mappings.applyToActions(item.ScopeName, item.CollectionName, actions)
	return item.EventTime, actions
}

func (c *connector) mapParallel(batch *models.Batch) [][]couchbase.CBActionDocument {
	return models.MapBatch(batch, 0, func(_ int, item *models.BatchItem) []couchbase.CBActionDocument {
		_, actions := c.mapBatchItem(item)
		return actions
	})
}

func (c *connector) handleBatch(batch *models.Batch) error {
	if batch == nil || len(batch.Items) == 0 || c.processor.IsClosed() {
		return nil
	}
	origItems := batch.Items
	var skipped uint64

	if c.batchMapper != nil {
		listenerTrace, shouldFinish := c.startListenerTrace()
		if shouldFinish {
			defer listenerTrace.Finish()
		}
		view := batch.View()
		mapStart := time.Now()
		var mapDur time.Duration
		mapRecorded := false
		defer func() {
			if !mapRecorded {
				mapDur = time.Since(mapStart)
			}
			c.processor.RecordMapperDuration(mapDur)
			c.processor.RecordSkippedEvents(skipped)
		}()
		mapped := c.batchMapper(view)
		mapDur = time.Since(mapStart)
		mapRecorded = true
		if len(mapped) > len(origItems) {
			logger.Log.Warn(
				"batch mapper returned more entries than batch items; ignoring trailing entries",
				"mapped", len(mapped),
				"items", len(origItems),
			)
		}
		c.processor.ProcessBatch(
			len(origItems),
			func(i int) (time.Time, []couchbase.CBActionDocument) {
				item := &origItems[i]
				if i >= len(mapped) || len(mapped[i]) == 0 {
					skipped++
					return item.EventTime, nil
				}
				actions := mapped[i]
				c.mappings.applyToActions(item.ScopeName, item.CollectionName, actions)
				return item.EventTime, actions
			},
			batch.Ack,
			batch.Commit,
		)
		return nil
	}

	if batch.Workers() > 1 && len(origItems) > 1 {
		start := time.Now()
		mapped := c.mapParallel(batch)
		c.processor.RecordMapperDuration(time.Since(start))
		c.processor.ProcessBatch(len(origItems), func(i int) (time.Time, []couchbase.CBActionDocument) {
			item := &origItems[i]
			if len(mapped[i]) == 0 {
				skipped++
			}
			return item.EventTime, mapped[i]
		}, batch.Ack, batch.Commit)
		c.processor.RecordSkippedEvents(skipped)
		return nil
	}

	var mapDur time.Duration
	var mappedCount uint64
	defer func() {
		if mappedCount > 0 {
			c.processor.RecordSkippedEvents(skipped)
			c.processor.RecordMapperDuration(mapDur)
		}
	}()
	c.processor.ProcessBatch(
		len(origItems),
		func(i int) (time.Time, []couchbase.CBActionDocument) {
			item := &origItems[i]
			mappedCount++
			start := time.Now()
			evTime, actions := c.mapBatchItem(item)
			mapDur += time.Since(start)
			if len(actions) == 0 {
				skipped++
			}
			return evTime, actions
		},
		batch.Ack,
		batch.Commit,
	)
	return nil
}

func isYAMLNullLiteral(s string) bool {
	switch s {
	case "", "~", "null", "Null", "NULL":
		return true
	default:
		return false
	}
}

func expandYAMLEnvNodes(node *yaml.Node) {
	if node == nil {
		return
	}
	if node.Kind == yaml.ScalarNode && (node.Tag == "!!str" || node.Tag == "") && strings.Contains(node.Value, "${") {
		replaced := false
		out := envPlaceholderPattern.ReplaceAllStringFunc(node.Value, func(match string) string {
			name := match[2 : len(match)-1]
			val, ok := os.LookupEnv(name)
			if !ok {
				return match
			}
			replaced = true
			return val
		})
		if replaced {
			node.Value = out
			if node.Style == 0 && !isYAMLNullLiteral(out) {
				node.Tag = ""
			} else if node.Style != 0 {
				node.Tag = "!!str"
			}
		}
	}
	for _, child := range node.Content {
		expandYAMLEnvNodes(child)
	}
}

func newConnectorConfigFromPath(path string) (*config.Config, error) {
	file, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(file, &doc); err != nil {
		return nil, err
	}
	expandYAMLEnvNodes(&doc)
	var c config.Config
	if doc.Kind != 0 {
		if err := doc.Decode(&c); err != nil {
			return nil, err
		}
	}
	return &c, nil
}

func newConfig(cf any) (*config.Config, error) {
	switch v := cf.(type) {
	case *config.Config:
		if v == nil {
			return nil, errors.New("config cannot be nil")
		}
		return v.Clone(), nil
	case config.Config:
		return v.Clone(), nil
	case string:
		return newConnectorConfigFromPath(v)
	default:
		return nil, errors.New("invalid config")
	}
}

type connectorOptions struct {
	mapper              Mapper
	batchMapper         BatchMapper
	sinkResponseHandler couchbase.SinkResponseHandler
	client              couchbase.Client
	md                  md.Metadata
	mdFunc              func(client dcpCouchbase.Client) md.Metadata
	customLogger        *slog.Logger
	metricCollectors    []prometheus.Collector
	useDefaultMapper    bool
	loggerSet           bool
	newDcpClientFn      func(*dcpConfig.Dcp, *config.Config, int64, *connector, connectorOptions) (dcp.Dcp, error)
}

func newDcpClient(
	dcpCfg *dcpConfig.Dcp,
	cfg *config.Config,
	maxBytes int64,
	conn *connector,
	opts connectorOptions,
) (dcp.Dcp, error) {
	batchCfg := models.BatchConfig{
		MaxEvents:     cfg.Couchbase.BatchSizeLimit,
		MaxBytes:      int(maxBytes),
		FlushInterval: cfg.Couchbase.BatchTickerDuration,
		AutoAck:       false,
	}
	if opts.loggerSet {
		return dcp.NewBatchDcpWithLogger(dcpCfg, batchCfg, conn.handleBatch, opts.customLogger)
	}
	return dcp.NewBatchDcp(dcpCfg, batchCfg, conn.handleBatch)
}

func isBuiltinDcpMetadataType(metadataType string) bool {
	switch metadataType {
	case "", dcpConfig.MetadataTypeCouchbase, dcpConfig.MetadataTypeFile, dcpConfig.MetadataTypeNoop:
		return true
	default:
		return false
	}
}

func prepareConnectorConfig(cf any, opts connectorOptions) (*config.Config, int64, error) {
	cfg, err := newConfig(cf)
	if err != nil {
		return nil, 0, err
	}
	if !opts.useDefaultMapper && opts.mapper == nil && opts.batchMapper == nil {
		return nil, 0, errors.New("mapper cannot be nil")
	}
	cpType, err := config.NormalizeCheckpointType(cfg.Dcp.Checkpoint.Type)
	if err != nil {
		return nil, 0, err
	}
	cfg.ApplyDefaults()
	cfg.Dcp.Checkpoint.Type = cpType
	if opts.client == nil {
		if err := cfg.Validate(); err != nil {
			return nil, 0, err
		}
	} else if err := cfg.Couchbase.ValidateRuntime(); err != nil {
		return nil, 0, err
	}
	maxBytes, err := config.ParseBatchByteSizeLimit(cfg.Couchbase.BatchByteSizeLimit)
	if err != nil {
		return nil, 0, err
	}
	return cfg, maxBytes, nil
}

func attachConnectorMetadata(dcpClient dcp.Dcp, opts connectorOptions) error {
	switch {
	case opts.md != nil:
		dcpClient.SetMetadata(opts.md)
	case opts.mdFunc != nil:
		custom := opts.mdFunc(dcpClient.GetClient())
		if custom == nil {
			return errors.New("metadata func returned nil")
		}
		dcpClient.SetMetadata(custom)
	}
	return nil
}

func newConnector(cf any, opts connectorOptions) (Connector, error) {
	cfg, maxBytes, err := prepareConnectorConfig(cf, opts)
	if err != nil {
		return nil, err
	}

	metadataType := strings.TrimSpace(cfg.Dcp.Metadata.Type)
	dcpCfg := cfg.Dcp.Clone()
	if (opts.md != nil || opts.mdFunc != nil) && !isBuiltinDcpMetadataType(metadataType) {
		dcpCfg.Metadata.Type = dcpConfig.MetadataTypeNoop
	}

	conn := &connector{
		mapper:               opts.mapper,
		batchMapper:          opts.batchMapper,
		useDefaultMapper:     opts.useDefaultMapper,
		mappings:             newCollectionMappingIndex(cfg.Couchbase),
		config:               cfg,
		shutdownDrainTimeout: defaultConnectorShutdownDrainTimeout,
	}
	conn.tracerComponent.Store(tracing.NewTracerComponent())

	var ownedClient couchbase.Client
	succeeded := false
	defer func() {
		if !succeeded {
			if conn.processor != nil {
				conn.processor.Close()
			} else if ownedClient != nil {
				ownedClient.Close()
			}
			if conn.dcp != nil {
				conn.dcp.Close()
			}
		}
	}()

	dcpFactory := opts.newDcpClientFn
	if dcpFactory == nil {
		dcpFactory = newDcpClient
	}
	dcpClient, err := dcpFactory(dcpCfg, cfg, maxBytes, conn, opts)
	if err != nil {
		logger.Log.Error("dcp error", "error", config.SanitizeCredentialsInText(err.Error()))
		return nil, err
	}
	conn.dcp = dcpClient

	if err := attachConnectorMetadata(dcpClient, opts); err != nil {
		return nil, err
	}
	if len(opts.metricCollectors) > 0 {
		dcpClient.SetMetricCollectors(opts.metricCollectors...)
	}
	printConfiguration(cfg.Couchbase)

	cbClient := opts.client
	if cbClient == nil {
		cbClient = couchbase.NewClient(&cfg.Couchbase)
		if err := cbClient.Connect(); err != nil {
			return nil, err
		}
		ownedClient = cbClient
	}
	conn.targetClient = couchbase.NewTargetClient(cfg, cbClient)

	processor, err := couchbase.NewProcessor(
		cfg,
		cbClient,
		dcpClient.Commit,
		opts.sinkResponseHandler,
		conn.targetClient,
	)
	if err != nil {
		return nil, err
	}
	conn.processor = processor

	dcpClient.SetEventHandler(&DcpEventHandler{
		processor:      conn.processor,
		isShuttingDown: conn.shuttingDown.Load,
	})
	dcpClient.SetMetricCollectors(&shutdownHookCollector{
		Collector: metric.NewMetricCollector(conn.processor, conn.GetMapperProcessLatencyMs),
		onClose:   conn.beginShutdown,
	})

	succeeded = true
	return conn, nil
}

// ConnectorBuilder configures and constructs a Connector (pointer-receiver preserved for compatibility).
type ConnectorBuilder struct {
	mapper              Mapper
	batchMapper         BatchMapper
	config              any
	sinkResponseHandler couchbase.SinkResponseHandler
	client              couchbase.Client
	md                  md.Metadata
	mdFunc              func(client dcpCouchbase.Client) md.Metadata
	customLogger        *slog.Logger
	metricCollectors    []prometheus.Collector
	useDefaultMapper    bool
	loggerSet           bool
}

// NewConnectorBuilder creates a builder defaulting to DefaultMapper.
// cfg accepts a YAML file path (string), config.Config, or *config.Config.
func NewConnectorBuilder(cfg any) *ConnectorBuilder {
	return &ConnectorBuilder{
		config:           cfg,
		mapper:           DefaultMapper,
		useDefaultMapper: true,
	}
}

// SetMapper registers a per-event mapper and clears any prior BatchMapper.
func (c *ConnectorBuilder) SetMapper(mapper Mapper) *ConnectorBuilder {
	c.mapper = mapper
	c.batchMapper = nil
	c.useDefaultMapper = false
	return c
}

// SetBatchMapper registers a micro-batch mapper and clears any prior Mapper.
func (c *ConnectorBuilder) SetBatchMapper(mapper BatchMapper) *ConnectorBuilder {
	c.batchMapper = mapper
	c.mapper = nil
	c.useDefaultMapper = false
	return c
}

// SetLogger passes a custom *slog.Logger to go-dcp during Build() without mutating global state prematurely.
func (c *ConnectorBuilder) SetLogger(l *slog.Logger) *ConnectorBuilder {
	c.customLogger = l
	c.loggerSet = true
	return c
}

// SetSinkResponseHandler registers per-action write outcome callbacks.
func (c *ConnectorBuilder) SetSinkResponseHandler(sinkResponseHandler couchbase.SinkResponseHandler) *ConnectorBuilder {
	c.sinkResponseHandler = sinkResponseHandler
	return c
}

// SetClient supplies a pre-connected couchbase.Client (useful for tests or shared clients).
func (c *ConnectorBuilder) SetClient(client couchbase.Client) *ConnectorBuilder {
	c.client = client
	return c
}

// SetMetadata injects a custom checkpoint metadata store, clearing SetMetadataFunc.
func (c *ConnectorBuilder) SetMetadata(metadata md.Metadata) *ConnectorBuilder {
	c.md = metadata
	c.mdFunc = nil
	return c
}

// SetMetadataFunc injects a custom metadata factory, clearing SetMetadata.
func (c *ConnectorBuilder) SetMetadataFunc(mdFunc func(client dcpCouchbase.Client) md.Metadata) *ConnectorBuilder {
	c.mdFunc = mdFunc
	c.md = nil
	return c
}

// SetMetricCollectors registers additional Prometheus collectors on /metrics.
func (c *ConnectorBuilder) SetMetricCollectors(collectors ...prometheus.Collector) *ConnectorBuilder {
	c.metricCollectors = append(c.metricCollectors, collectors...)
	return c
}

// Build validates configuration, connects source DCP and target Couchbase, and returns a Connector.
func (c *ConnectorBuilder) Build() (Connector, error) {
	return newConnector(c.config, connectorOptions{
		mapper:              c.mapper,
		batchMapper:         c.batchMapper,
		sinkResponseHandler: c.sinkResponseHandler,
		client:              c.client,
		md:                  c.md,
		mdFunc:              c.mdFunc,
		customLogger:        c.customLogger,
		metricCollectors:    slices.Clone(c.metricCollectors),
		useDefaultMapper:    c.useDefaultMapper,
		loggerSet:           c.loggerSet,
	})
}

func printConfiguration(cfg config.Couchbase) {
	configJSON, err := json.Marshal(cfg)
	if err != nil {
		logger.Log.Warn("failed to marshal target couchbase configuration", "error", err)
		return
	}
	dst := &bytes.Buffer{}
	if err := json.Compact(dst, configJSON); err != nil {
		logger.Log.Warn("failed to compact target couchbase configuration", "error", err)
		return
	}
	logger.Log.Info("using target couchbase config", "config", dst.String())
}
