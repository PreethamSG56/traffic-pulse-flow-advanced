"""
etl package — Medallion Architecture Pipeline
  extract.py   → Bronze (raw)
  transform.py → Silver (clean)
  aggregate.py → Gold  (aggregated)
  agent.py     → Transfer Agents orchestrating bucket-to-bucket moves
"""
