\set ON_ERROR_STOP ON 

CREATE EXTENSION IF NOT EXISTS timescaledb;

SELECT create_hypertable(
    'silver.vehicle_position',
    by_range('tst',INTERVAL '1 hours')
);
ALTER TABLE silver.vehicle_position SET(
    timescaledb.enable_columnstore,
    timescaledb.segmentby = 'oper,veh',
    timescaledb.orderby = 'tst DESC'
);

CALL add_columnstore_policy('silver.vehicle_position',after => INTERVAL '6 hours');

SELECT add_retention_policy(
    'silver.vehicle_position',
    drop_after        => INTERVAL '3 days',
    schedule_interval => INTERVAL '1 hour'
);