"""Sentiment source adapters with Tushare-compatible normalized schemas.

The IRM Q&A and announcement collectors live here.  Their core field names
mirror Tushare Pro (``irm_qa_sh`` / ``irm_qa_sz`` / ``anns_d``) so a future
switch to Tushare is a source mapping change, not a downstream schema
migration.  Source-specific fields are kept outside the core.
"""

__all__ = []
