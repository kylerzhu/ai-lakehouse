-- 模型价格维表，单位：美元 / 百万 token。数据来自 infra/prices.csv（make init-prices）。
-- hist 按生效区间保存历史，供批处理重算；current 每个模型一行，供 lookup join，避免关联出多行。
CREATE TABLE IF NOT EXISTS paimon.ops.dim_model_price_hist (
  `model`        STRING,
  effective_from DATE,
  effective_to   DATE,            -- NULL 表示当前价格
  input_price    DECIMAL(10, 4),
  cached_price   DECIMAL(10, 4),
  output_price   DECIMAL(10, 4),
  PRIMARY KEY (`model`, effective_from) NOT ENFORCED
) WITH ('bucket' = '1');

CREATE TABLE IF NOT EXISTS paimon.ops.dim_model_price_current (
  `model`      STRING,
  input_price  DECIMAL(10, 4),
  cached_price DECIMAL(10, 4),
  output_price DECIMAL(10, 4),
  PRIMARY KEY (`model`) NOT ENFORCED
) WITH ('bucket' = '1');
