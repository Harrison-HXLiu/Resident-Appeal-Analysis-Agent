-- D5 indexes (secondary; built after bulk load).
CREATE INDEX IF NOT EXISTS idx_ri_city_quarter ON rads_research.research_identity (reporting_city_id, quarter_effective);
CREATE INDEX IF NOT EXISTS idx_ri_quarter ON rads_research.research_identity (quarter_effective);
CREATE INDEX IF NOT EXISTS idx_ri_l1 ON rads_research.research_identity (v3_topic_l1_id);
CREATE INDEX IF NOT EXISTS idx_ri_l2 ON rads_research.research_identity (v3_topic_l2_id);
CREATE INDEX IF NOT EXISTS idx_ri_ctype ON rads_research.research_identity (predicted_ctype);
-- department_normalized can exceed the btree key limit (up to 1603 chars -> ~4.8KB UTF-8),
-- so equality lookups use a hash expression index instead of a plain btree.
CREATE INDEX IF NOT EXISTS idx_ri_dept_md5 ON rads_research.research_identity (md5(department_normalized));
CREATE INDEX IF NOT EXISTS idx_ri_platform ON rads_research.research_identity (platform_raw);
CREATE INDEX IF NOT EXISTS idx_ri_eligible ON rads_research.research_identity (statistics_eligible);
