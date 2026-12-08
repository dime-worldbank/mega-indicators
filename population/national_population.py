# Databricks notebook source
# MAGIC %pip install wbgapi

# COMMAND ----------

# MAGIC %run ../utils

# COMMAND ----------

# MAGIC %run ../config

# COMMAND ----------

import pandas as pd

# COMMAND ----------

indicators = ['SP.POP.TOTL', 'SP.POP.TOTL.FE.IN']
col_names = ['population', 'population_female']

# Population Estimates and Projections (source 40) carries the same series as WDI (source 2)
# with identical history, and continues past WDI's last year with projections to 2050.
# Every year for every country comes from this one database.
WB_POPULATION_PROJECTIONS_DB = 40
WB_WDI_DB = 2

# COMMAND ----------

long_dfs = []
for series, col_name in zip(indicators, col_names):
    df = wb.data.DataFrame(series, db=WB_POPULATION_PROJECTIONS_DB, skipBlanks=True).reset_index()
    long_df = df.melt(id_vars='economy', var_name='year', value_name=col_name)
    long_df = long_df.dropna(subset=col_name)
    long_df['year'] = long_df['year'].str.replace('YR', '')
    long_df = long_df.astype({'year': 'int'})
    long_dfs.append(long_df)

merged_df = long_dfs[0]
for df in long_dfs[1:]:
    merged_df = pd.merge(merged_df, df, on=['economy', 'year'])

merged_df

# COMMAND ----------

# Years after the last one WDI publishes are projections, not estimates.
last_estimate_year = int(next(wb.data.fetch('SP.POP.TOTL', 'WLD', mrnev=1, db=WB_WDI_DB))['time'].replace('YR', ''))
assert merged_df.year.max() > last_estimate_year, f'Expected projections past {last_estimate_year}, got {merged_df.year.max()}'
merged_df['is_projection'] = merged_df.year > last_estimate_year
last_estimate_year

# COMMAND ----------

country_df = read_table('country', columns=['country_name', 'country_code', 'region'])
country_df

# COMMAND ----------

pop_df = pd.merge(merged_df, country_df, left_on='economy', right_on='country_code', how='left')[['country_name', 'country_code', 'region', 'year', *col_names, 'is_projection']]
pop_df

# COMMAND ----------

write_table(pop_df, 'population')
