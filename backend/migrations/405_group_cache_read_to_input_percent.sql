-- 缓存命中转输入：按分组配置把真实 cache_read token 的一定百分比改计入普通输入。
-- 只影响结算与展示，不改变上游真实命中；0 表示关闭。
ALTER TABLE groups
    ADD COLUMN IF NOT EXISTS cache_read_to_input_percent DECIMAL(10, 4) NOT NULL DEFAULT 0;

COMMENT ON COLUMN groups.cache_read_to_input_percent IS '真实 cache_read token 转计入普通输入的百分比（0-100）';
