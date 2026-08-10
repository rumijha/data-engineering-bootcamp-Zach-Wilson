-- DROP TABLE host_activity_reduced;
CREATE TABLE host_activity_reduced (
    month              DATE,          
    host               TEXT,
    hit_array          INT[],         
    unique_visitors    NUMERIC[],     
    PRIMARY KEY (month, host)
);