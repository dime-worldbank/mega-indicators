# Databricks notebook source
# MAGIC %run ./config

# COMMAND ----------

# MAGIC %run ./utils

# COMMAND ----------

# Consumer price index (annual average) from the IMF World Economic Outlook, series PCPI,
# every economy in one request (utils.py's imf_weo_fetch). It replaced WDI's FP.CPI.TOTL in
# December 2026: where both exist the two agree to within 0.5 pp of annual inflation in 83%
# of country-years, but WDI stops in 2014 for Yemen and 2016 for Congo, Dem. Rep. and
# Venezuela, never had Argentina or Somalia, and reaches 2025 for 169 countries where WEO
# has actual 2025 data for 180.
#
# - Projections are kept and flagged: is_projection is true for every year after the
#   economy's LATEST_ACTUAL_ANNUAL_DATA attribute. WEO projects about five years ahead
#   and revises the projections each April and October.
# - WEO publishes each index on the IMF's base year for that economy (Kenya 2000, Togo
#   2023). Each series is rebased to REBASE_YEAR = 100, WDI's convention, or to its first
#   year when it starts later (Yemen 2014); base_year says which year is 100.
# - 16 economies report on fiscal years, which WEO maps FY(t-1/t) -> t: Pakistan's "2024"
#   is July 2023 to June 2024. is_fiscal_year flags them.
# - IMF codes differ from the World Bank's for Kosovo and West Bank and Gaza; the inner
#   join to the country table keeps countries only, so Taiwan (no WB code) drops out.
import pandas as pd

IMF_TO_WB_CODES = {'KOS': 'XKX', 'WBG': 'PSE'}
REBASE_YEAR = 2010

weo = imf_weo_fetch('PCPI')
if weo.empty:
    raise RuntimeError('WEO PCPI: no records returned')
no_latest_actual = weo['latest_actual'].isna()
if no_latest_actual.any():
    print(f"left out, no LATEST_ACTUAL_ANNUAL_DATA to tell actual from projected years: "
          f"{sorted(weo.loc[no_latest_actual, 'country_code'].unique())}")
    weo = weo[~no_latest_actual]

df = weo.rename(columns={'value': 'cpi'})
df['is_projection'] = df['year'] > df['latest_actual'].map(imf_weo_actual_year)
df['is_fiscal_year'] = df['latest_actual'].map(imf_weo_is_fiscal_year)
df['country_code'] = df['country_code'].replace(IMF_TO_WB_CODES)
df = df[['country_code', 'year', 'cpi', 'is_fiscal_year', 'is_projection']].sort_values(['country_code', 'year'])
df

# COMMAND ----------

# Rebase: REBASE_YEAR = 100 where the series has that year, else its first year = 100.
has_rebase_year = df.loc[df['year'] == REBASE_YEAR, 'country_code']
first_year = df.groupby('country_code')['year'].transform('min')
df['base_year'] = first_year.where(~df['country_code'].isin(has_rebase_year), REBASE_YEAR)
base = df[df['year'] == df['base_year']].set_index('country_code')['cpi']
assert base.index.is_unique and (base > 0).all(), 'every series needs one positive base value'
assert not df.loc[df['year'] == df['base_year'], 'is_projection'].any(), 'a series is rebased on an actual year, not a projection'
df['cpi'] = df['cpi'] / df['country_code'].map(base) * 100

country_df = read_table('country', columns=['country_name', 'country_code', 'is_aggregate'])
country_df = country_df[country_df['is_aggregate'].ne(True)].drop(columns='is_aggregate')
df = pd.merge(df, country_df, on='country_code', how='inner')
df = df[['country_name', 'country_code', 'year', 'cpi', 'base_year', 'is_fiscal_year', 'is_projection']].sort_values(['country_name', 'year'], ignore_index=True)
df

# COMMAND ----------

write_table(df, 'consumer_price_index')
