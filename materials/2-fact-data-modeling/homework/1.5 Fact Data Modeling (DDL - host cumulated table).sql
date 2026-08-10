-- DROP TABLE hosts_cumulated;
CREATE TABLE hosts_cumulated (
    host                      TEXT,
	month_start				       DATE,
	metric_name 			   TEXT,
    host_activity_datelist    DATE[],   -- array of activity dates for this host
    PRIMARY KEY (host, month_start, metric_name)
);