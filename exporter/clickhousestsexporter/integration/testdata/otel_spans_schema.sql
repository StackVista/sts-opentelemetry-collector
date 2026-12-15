CREATE TABLE IF NOT EXISTS `otel`.`otel_resources_v1` UUID '3eec528d-3310-3e70-9141-23dac087c8b4'
(
    `Timestamp` DateTime64(9, 'UTC') CODEC(Delta, ZSTD(1)),
    `ResourceRef` UUID CODEC(ZSTD(1)),
    `Strings` Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    `Ints` Map(LowCardinality(String), Int64) CODEC(ZSTD(1)),
    `Doubles` Map(LowCardinality(String), Float64) CODEC(ZSTD(1)),
    `Bools` Map(LowCardinality(String), Bool) CODEC(ZSTD(1)),
    `Other` Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    `AuthScope` Array(LowCardinality(String)),
    INDEX idx_res_attr_key mapKeys(`Strings`) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_res_attr_value mapValues(`Strings`) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_res_int_key mapKeys(`Ints`) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_res_int_value mapValues(`Ints`) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_attribute_filter (mapValues(`Strings`), mapValues(`Ints`), mapKeys(`Doubles`), mapKeys(`Bools`), mapKeys(`Other`)) TYPE bloom_filter(0.01) GRANULARITY 1
)
ENGINE = ReplacingMergeTree(`Timestamp`)
ORDER BY (`ResourceRef`, arraySort(arrayDistinct(`AuthScope`)))
TTL toDateTime(`Timestamp`) + toIntervalDay(9)
SETTINGS index_granularity = 512;

CREATE TABLE IF NOT EXISTS `otel`.`otel_traces_v1` UUID '7d86ac3b-7a70-3572-92ab-e5620447a17d'
(
    Timestamp DateTime64(9, 'UTC') CODEC(Delta, ZSTD(1)),
    ResourceRef UUID CODEC(ZSTD(1)),
    TraceId FixedString(16) CODEC(ZSTD(1)),
    SpanId FixedString(8) CODEC(ZSTD(1)),
    ParentSpanId FixedString(8) CODEC(ZSTD(1)),
    TraceState String CODEC(ZSTD(1)),
    SpanName LowCardinality(String) CODEC(ZSTD(1)),
    SpanKind LowCardinality(String) CODEC(ZSTD(1)),
    ServiceName LowCardinality(String) CODEC(ZSTD(1)),
    ScopeName String CODEC(ZSTD(1)),
    ScopeVersion String CODEC(ZSTD(1)),
    ScopeStrings Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    ScopeInts Map(LowCardinality(String), Int64) CODEC(ZSTD(1)),
    ScopeDoubles Map(LowCardinality(String), Float64) CODEC(ZSTD(1)),
    ScopeBools Map(LowCardinality(String), Bool) CODEC(ZSTD(1)),
    ScopeOther Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    Strings Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    Ints Map(LowCardinality(String), Int64) CODEC(ZSTD(1)),
    Doubles Map(LowCardinality(String), Float64) CODEC(ZSTD(1)),
    Bools Map(LowCardinality(String), Bool) CODEC(ZSTD(1)),
    Other Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    Duration Int64 CODEC(ZSTD(1)),
    StatusCode LowCardinality(String) CODEC(ZSTD(1)),
    StatusMessage String CODEC(ZSTD(1)),
    SpanParentType LowCardinality(String) CODEC(ZSTD(1)),
    Events Nested
    (
        Timestamp DateTime64(9),
        Name LowCardinality(String),
        Attributes Map(LowCardinality(String), String)
    ) CODEC(ZSTD(1)),
    Links Nested
    (
        TraceId FixedString(16),
        SpanId FixedString(8),
        TraceState String,
        Attributes Map(LowCardinality(String), String)
    ) CODEC(ZSTD(1)),
    AuthScope Array(LowCardinality(String)),
    INDEX idx_trace_id TraceId TYPE bloom_filter(0.001) GRANULARITY 1,
    INDEX idx_strings_key mapKeys(Strings) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_strings_value mapValues(Strings) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_ints_key mapKeys(Ints) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_ints_value mapValues(Ints) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_attribute_filter (mapValues(`Strings`), mapValues(`Ints`), mapKeys(`Doubles`), mapKeys(`Bools`), mapKeys(`Other`)) TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_duration Duration TYPE minmax GRANULARITY 1,
    INDEX idx_scope_name ScopeName TYPE bloom_filter(0.001) GRANULARITY 1,
    INDEX idx_scope_version ScopeVersion TYPE bloom_filter(0.001) GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY toDate(Timestamp)
ORDER BY (ServiceName, ResourceRef, SpanName, toUnixTimestamp(Timestamp), TraceId)
TTL toDateTime(Timestamp) + toIntervalDay(7)
SETTINGS index_granularity = 8192, ttl_only_drop_parts = 1;

CREATE TABLE IF NOT EXISTS `otel`.`otel_traces_trace_id_ts_v1` UUID 'e92626d6-67a6-35c1-bb6a-8b331382b126'
(
    TraceId FixedString(16) CODEC(ZSTD(1)),
    Start DateTime64(9, 'UTC') CODEC(Delta, ZSTD(1)),
    End DateTime64(9, 'UTC') CODEC(Delta, ZSTD(1)),
    INDEX idx_trace_id TraceId TYPE bloom_filter(0.01) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY (TraceId, toUnixTimestamp(Start))
TTL toDateTime(End) + toIntervalDay(8)
SETTINGS index_granularity = 8192;

CREATE MATERIALIZED VIEW IF NOT EXISTS `otel`.`otel_traces_trace_id_ts_v1_mv` UUID 'acc2aa15-6396-340c-a31b-f1d5c309cd96' TO `otel`.`otel_traces_trace_id_ts_v1` AS
SELECT
    TraceId,
    min(Timestamp) AS Start,
    max(Timestamp + toIntervalNanosecond(Duration)) AS End
FROM `otel`.`otel_traces_v1`
WHERE TraceId != toFixedString('', 16)
GROUP BY TraceId;

CREATE TABLE IF NOT EXISTS `otel`.`otel_traces_field_values_v1` UUID '48371b3c-6c0f-32be-82d7-d786bab2df34'
(
    FieldType LowCardinality(String),
    FieldName String,
    Value String,
    AuthScope Array(LowCardinality(String)),
    Timestamp DateTime64(9, 'UTC') CODEC(Delta(8), ZSTD(1))
)
ENGINE = ReplacingMergeTree(Timestamp)
ORDER BY (FieldType, FieldName, Value, arraySort(arrayDistinct(AuthScope)))
TTL toDateTime(Timestamp) + toIntervalDay(7)
SETTINGS index_granularity = 2048;

CREATE MATERIALIZED VIEW IF NOT EXISTS `otel`.`otel_traces_field_values_v1_resource_attr_mv` UUID '4a46cb10-ee8c-38fb-99e1-979746d1a947' TO `otel`.`otel_traces_field_values_v1` AS
SELECT DISTINCT
    'resource_attribute' AS FieldType,
    kv.1 AS FieldName,
    kv.2 AS Value,
    AuthScope,
    now64(9) AS Timestamp
FROM `otel`.`otel_resources_v1`
ARRAY JOIN arrayConcat(
    CAST(`Strings`, 'Array(Tuple(String, String))'),
    arrayMap(k -> (k, ''), arrayConcat(
        mapKeys(`Ints`),
        mapKeys(`Doubles`),
        mapKeys(`Bools`),
        mapKeys(`Other`)
    ))
) AS kv;

CREATE MATERIALIZED VIEW IF NOT EXISTS `otel`.`otel_traces_field_values_v1_span_attr_mv` UUID 'a3f3c70c-2843-3c64-8a85-01f921180eab' TO `otel`.`otel_traces_field_values_v1` AS
SELECT DISTINCT
    'span_attribute' AS FieldType,
    kv.1 AS FieldName,
    kv.2 AS Value,
    AuthScope,
    now64(9) AS Timestamp
FROM `otel`.`otel_traces_v1`
ARRAY JOIN arrayConcat(
    CAST(`Strings`, 'Array(Tuple(String, String))'),
    arrayMap(k -> (k, ''), arrayConcat(
        mapKeys(`Ints`),
        mapKeys(`Doubles`),
        mapKeys(`Bools`),
        mapKeys(`Other`)
    ))
) AS kv;

CREATE MATERIALIZED VIEW IF NOT EXISTS `otel`.`otel_traces_field_values_v1_scope_attr_mv` UUID 'f05fc8f5-ff1a-310f-90f9-84a87617da30' TO `otel`.`otel_traces_field_values_v1` AS
SELECT DISTINCT
    'scope_attribute' AS FieldType,
    kv.1 AS FieldName,
    kv.2 AS Value,
    AuthScope,
    now64(9) AS Timestamp
FROM `otel`.`otel_traces_v1`
ARRAY JOIN arrayConcat(
    CAST(`ScopeStrings`, 'Array(Tuple(String, String))'),
    arrayMap(k -> (k, ''), arrayConcat(
        mapKeys(`ScopeInts`),
        mapKeys(`ScopeDoubles`),
        mapKeys(`ScopeBools`),
        mapKeys(`ScopeOther`)
    ))
) AS kv;

CREATE MATERIALIZED VIEW IF NOT EXISTS `otel`.`otel_traces_field_values_v1_fields_mv` UUID '53859cc0-a46d-3895-bea6-d820466102e8' TO `otel`.`otel_traces_field_values_v1` AS
SELECT DISTINCT
    'field' AS FieldType,
    kv.1 AS FieldName,
    kv.2 AS Value,
    AuthScope,
    now64(9) AS Timestamp
FROM `otel`.`otel_traces_v1`
ARRAY JOIN [
    ('service.name', toString(ServiceName)),
    ('span.name', toString(SpanName)),
    ('scope.name', ScopeName),
    ('scope.version', ScopeVersion)
] AS kv
WHERE kv.2 != '';
