-- DROP TYPE film_stats;
 CREATE TYPE film_stats AS (
                         filmid TEXT,
                         film   TEXT,
                         votes  INTEGER,
                         rating REAL                         
                       );

-- DROP TYPE quality_class;
 CREATE TYPE quality_class AS
     ENUM ('star', 'good', 'average', 'bad');

-- DROP TABLE actors;
 CREATE TABLE actors (
    actorid	        TEXT,
    actor	          TEXT,
    films           film_stats[],
    quality_class   quality_class,
    is_active       BOOLEAN,
    current_year            INTEGER,
    PRIMARY KEY (actorid, current_year)
 );