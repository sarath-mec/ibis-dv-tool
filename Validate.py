import math
from datetime import datetime, timezone
from collections import OrderedDict
import traceback
import numpy as np
import pandas as pd
from fuzzywuzzy import process as fuzzy_match
from pandas.api.types import is_numeric_dtype, is_string_dtype, is_bool_dtype, is_datetime64_any_dtype
import ibis
import yaml
#=============================================================================================================
def log(msg):
  """
  [GLOBAL] This method prints log messages regardless of any debug settings.

  Parameters:
    msg (str): The log message to be printed.
  """
  print(msg)
#=============================================================================================================
def concat_dfs(*dfs):
  """
  [GLOBAL] Concatenates multiple DataFrames along the row axis.

  Parameters:
    *dfs (DataFrame): Variable number of DataFrames to be concatenated.

  Returns:
    DataFrame: A single DataFrame obtained by concatenating all input DataFrames along the row axis.
               The index is reset, ignoring the original indices of the input DataFrames.
  """
  return (pd.concat(dfs, axis=0, ignore_index=True, sort=False))
#=============================================================================================================
def get_ibis_table(ibis_con, table_name, select_columns: list=None):
  """
  [GLOBAL] Retrieves the IBIS table object based on the schema_flag.

  Parameters:
    ibis_con: Connection to the IBIS database.
    table_name (name): Table name seperated by dot, Database, schema (if available), and table name.
    select_columns (list): List of select columns

  Returns:
    Table: IBIS table object corresponding to the specified table.
  """
  db_table = table_name.split('.')
  if len(db_table) == 3 :
    database, schema, table = db_table
    table_name = f"{schema}.{table}"
  else:
    database, table = db_table
    table_name = f"{database}.{table}"

  # Build Dynamic SQL
  if select_columns:
    # Quote the Columns to protect from special keywrods, group etc
    alias_sql = 'SELECT ' + ', '.join([ f"{col} AS col{i}" for i, col in enumerate(select_columns)]) + ' FROM ' + table_name
  else:
    alias_sql = 'SELECT 1 AS col1 FROM ' + table_name

  # Return IBIS Table
  ibis_table = ibis_con.sql(alias_sql)
  return ibis_table
#=============================================================================================================
def _ignore_metadata(meta_df, schema_flag, ignore_list, mode):
  """
  [GLOBAL] [Internal] Drop rows from a DataFrame based on specified ignore prefixes and conditions.

  Parameters:
    meta_df (pd.DataFrame): The DataFrame to be modified.
    schema_flag (bool): Whether schema is present or not
    ignore_list (list): A list of prefixes to ignore when dropping rows.
    mode (str): Indicating the mode of operation
          If 'tbls', the function ignores prefixes up to the table level
          If 'cols', the function ignores prefixes up to the column level
          If 'dtypes', the function ignores data_types

  Returns:
      None: Inplace Modification of Input meta_df Dataframe
  """
  ignore_list = ignore_list if isinstance(ignore_list, list) else []

  # Add Ignore Message to Datatypes
  if mode == 'dtypes':
      for dtype in ignore_list:
        meta_df.loc[meta_df['data_type']==dtype, 'col_ignore'] += f"[{dtype}] Datatype;"

  # Drop Tables and Columns based on Mode
  elif mode in ('tbls', 'cols'):

    # Drop Target Result Tables
    if mode == 'tbls':
      ignore_tbls = ['__mapped_tables','__mapped_columns','__data_validation']
      for table_name in ignore_tbls:
        meta_df.drop(meta_df[meta_df['table'].str.startswith(table_name)].index, inplace=True)

    # If Column Mode, add a factor for column
    factor = 1 if mode == 'cols' else 0

    for ignore_prefix in ignore_list:
      prefix_split = ignore_prefix.split('.')         # Get the Prefix Splits
      database = schema = table = column = None       # Reset Database, Schema, Table and Column

      # Find the Database, Schema, Table and Column, based on mode
      if schema_flag and len(prefix_split) == 3+factor:
        database = prefix_split[0]
        schema = prefix_split[1]
        table = prefix_split[2]
        column = prefix_split[3] if factor else None
      elif schema_flag and len(prefix_split) == 2+factor:
        schema = prefix_split[0]
        table = prefix_split[1]
        column = prefix_split[2] if factor else None
      elif not schema_flag and len(prefix_split) == 2+factor:
        database = prefix_split[0]
        table = prefix_split[1]
        column = prefix_split[2] if factor else None
      elif len(prefix_split) == 1+factor:
        table = prefix_split[0]
        column = prefix_split[1] if factor else None
      elif factor and len(prefix_split) == 1:
        column = prefix_split[0]

      # Find the True List of Database, Schema and Table if determined
      mask_database = (meta_df['database'] == database) if database is not None else True
      mask_schema = (meta_df['schema'] == schema) if schema is not None else True
      mask_table = (meta_df['table'] == table) if table is not None else True

      # And List into Ignored Prefixes
      if mode == 'tbls':
        meta_df.loc[mask_database & mask_schema & mask_table, 'tbl_ignore'] += f"Table Prefix: `{ignore_prefix}`;"
      elif mode == 'cols':
        mask_column = (meta_df['column'] == column) if column is not None else True
        meta_df.loc[mask_database & mask_schema & mask_table & mask_column, 'col_ignore'] += f"Column Prefix: `{ignore_prefix}`;"
#=============================================================================================================
def get_metadata_df(ibis_con, config, meta_view: str=None):
  """
  [GLOBAL] Retrieves metadata information from an IBIS connection and returns it as a DataFrame.
  Note: It will also Remove the Results table, Ignore Tables & Columns from Configuration
  | database | schema (if available) | table | column_order | column | data_type | key_order | key_column |

  Parameters:
    ibis_con: Connection to the IBIS database.
    config (dict): A dictionary containing configuration settings, including a list of prefixes to ignore.
    meta_view (str, optional): Name of the metadata view to query. Defaults to None.

  Returns:
    tuple: A tuple containing the metadata DataFrame and a boolean flag indicating whether the schema
           information is available or not.
                                  | columns:dict { column: data_type } | key_columns:list |
      | database | schema | table |
  """
  # Default View
  if not meta_view:
    meta_view = '__validate_metadata_view'

  # Read Source Metadata
  meta_df = ibis_con.table(name=meta_view).to_pandas()

  # Remove Schema if not available and set the flag
  group_cols = ['database','schema','table']
  schema_flag = True
  if 'schema' not in meta_df.columns:
    schema_flag = False
    group_cols.remove('schema')

  # Ignore based on Ignore Config
  meta_df['tbl_ignore'] = ''
  meta_df['col_ignore'] = ''
  _ignore_metadata(meta_df, schema_flag, config.get('ignore_tbls'), 'tbls')     # Ignore Tables from Configuration
  _ignore_metadata(meta_df, schema_flag, config.get('ignore_cols'), 'cols')     # Ignore Columns from Configuration
  _ignore_metadata(meta_df, schema_flag, config.get('ignore_dtypes'), 'dtypes') # Ignore Column Datatypes from Configuration
  meta_df[['tbl_ignore','col_ignore']] = meta_df[['tbl_ignore','col_ignore']].replace('', None) # Replace to None is important as it is used to know if ignore or not

  # Group and Merge the Dataframe
  meta_df = meta_df.sort_values(group_cols + ['column_order']).groupby(group_cols).apply(
          lambda x: pd.Series({
                        'tbl_ignore': x['tbl_ignore'].max(),
                        'columns': { z[0]: { 'key_flag':bool(z[1]), 'data_type':z[2], 'col_ignore':z[3] } for z in zip(x['column'],x['key_column'],x['data_type'],x['col_ignore']) },
                        }))

  # Return Merged Dataframe & Schema Flag
  return (meta_df, schema_flag)
#=============================================================================================================
def create_tgt_result_table(run_id, ibis_con, tbl_name, schema, df_result):
  """
  [GLOBAL] function to create a target result table and returns the Ordered DataFrame.

  Parameters:
    run_id (str): Run ID from which we need to get the Mappings
    ibis_con (ibis.backends): Target IBIS Connection
    tbl_name (str): The name of the target result table.
    schema (dict): An Ordered dictionary containing Dataframe Schema
    df_result (pd.DataFrame): The result DataFrame to be stored.

  Returns:
      pd.DataFrame: The Ordered DataFrame according to schema
  """
  # Insert Data to Table
  tbl_name = f"{tbl_name}_{run_id}"
  try:
    # Convert Result Dataframe Datatypes Wherever Not NA
    for column, datatype in schema.items():
      not_empty_mask = df_result[column].notna()
      df_result.loc[not_empty_mask, column] = df_result.loc[not_empty_mask, column].astype(datatype)

    # Get Result Dataframe with all columns in schema order
    df_empty = pd.DataFrame( { k: pd.Series(dtype=v) for k,v in schema.items() } )
    df_result = concat_dfs(df_result, df_empty)
    df_result = df_result[schema.keys()]

    # If Empty
    if df_result.empty:
      log(f"[INFO] Empty Results -> Target Table '{tbl_name}'")
      tbl_result = ibis_con.create_table(tbl_name, schema=ibis.schema(schema), overwrite=True)
    else:
      # self.ibis_con.insert(tbl_name, obj=df_result) #smks not supported now
      log(f"[INFO] Writing Results -> Target Table '{tbl_name}'")
      tbl_result = ibis_con.create_table(tbl_name, schema=ibis.schema(schema), obj=df_result, overwrite=True)
  except Exception as ex:
    log(f"[WARNING] create_tgt_result_table(): {type(ex).__name__}: {ex}")
  return df_result
#=============================================================================================================
def generate_yaml_config(df_mapped_tables, df_mapped_columns, show_errors: bool=True, yaml_format: bool=True):
  """
  [GLOBAL] Generate YAML format Config based on mapped tables and columns parameters

  Parameters:
    df_mapped_tables (pd.DataFrame): Source to Target Table Mapping Dataframe
    df_mapped_columns (pd.DataFrame): Source to Target Column Mapping Dataframe
    show_errors (bool): If True, includes tables and columns with errors in the output. Default is False.
    yaml_format (bool): If True, return output as YAML string, else List. Default is True

  Returns:
    str: YAML-formatted string containing table and column details.
  """
  yaml_full_list = []
  for tbl_map in df_mapped_tables.to_dict('records'):
    # Generate YAML Conig Details
    src_database = tbl_map['src_database'] if not pd.isna(tbl_map['src_database']) else None
    src_table = tbl_map['src_table'] if not pd.isna(tbl_map['src_table']) else None
    tgt_database = tbl_map['tgt_database'] if not pd.isna(tbl_map['tgt_database']) else None
    tgt_table = tbl_map['tgt_table'] if not pd.isna(tbl_map['tgt_table']) else None

    # Ignore Tables with Errors
    error = False
    if not src_table or not tgt_table or tbl_map['validation_method'] in ('ignore','error','exception'):
      error = True

    # Generate Table Level Dict
    tbl_dict = {}
    tbl_dict['src_db_table'] = f'{src_database}.{src_table}' if src_table else '<[ERROR] Source Table>'
    tbl_dict['tgt_db_table'] = f'{tgt_database}.{tgt_table}' if tgt_table else '<[ERROR] Target Table>'
    tbl_dict['validation_method'] = tbl_map['validation_method'] if tbl_map['validation_method'] not in ('ignore','error','exception') else f"<{tbl_map['comment']}>"
    tbl_dict['validation_method'] = 'auto' if tbl_dict['validation_method'] == 'skip' else tbl_dict['validation_method']
    if not pd.isna(tbl_map['detailed_row_limit']):
      tbl_dict['detailed_row_limit'] = int(tbl_map['detailed_row_limit'])
    if not pd.isna(tbl_map['summary_batches']):
      tbl_dict['summary_batches'] = int(tbl_map['summary_batches'])
    if not pd.isna(tbl_map['src_batch_split_key']):
      tbl_dict['src_batch_split_key'] = tbl_map['src_batch_split_key']

    # Loop through Table Columns
    index = 0
    src_key_cols = []
    src_matched_cols = {}
    tbl_col_dict = df_mapped_columns.loc[df_mapped_columns['src_table'] == tbl_map['src_table']][['src_column','tgt_column','src_key_flag','comment']].to_dict('records')
    for col_map in tbl_col_dict:
      src_column = col_map['src_column'] if not pd.isna(col_map['src_column']) else None
      tgt_column = col_map['tgt_column'] if not pd.isna(col_map['tgt_column']) else None
      src_key_flag = col_map['src_key_flag'] if not pd.isna(col_map['src_key_flag']) else False
      col_comment = col_map['comment'] if not pd.isna(col_map['comment']) else None
      
      # proceed only if no column error
      if not show_errors and ( not src_column or not tgt_column or col_comment):
        continue # go to next column if skip column error

      # Append src_key_cols
      if src_column and src_key_flag:
        src_key_cols.append(src_column)

      # Append src_matched_cols
      if src_column:
        src_matched_cols[src_column] = tgt_column if tgt_column else '<[ERROR] Target Column>'
      else:
        index += 1
        src_column = f'<[ERROR] Source Column {index}>'
        src_matched_cols[src_column] = tgt_column if tgt_column else '<[ERROR] Target Column>'
      
      # Ignore Comments
      if col_comment and '[IGNORE]' in col_comment:
        src_matched_cols[src_column] += f" # {col_comment}"

    # Table Error if No Keys and Columns
    if not src_key_cols or not src_matched_cols:
      error = True
    tbl_dict['src_key_cols'] = src_key_cols if src_key_cols else '<[ERROR] Source Keys>'
    tbl_dict['src_matched_cols'] = src_matched_cols if src_matched_cols else '<[ERROR] Source Matched Columns>'

    # Append the Table Dict to Yaml Full List
    if show_errors or not error:
      yaml_full_list.append(tbl_dict)

  # Return YAML Full List Output
  if yaml_format:
    return yaml.dump(yaml_full_list, allow_unicode=True, sort_keys=False, indent=4, width=150)
  else:
    return yaml_full_list
#=============================================================================================================
def fetch_yaml_config(run_id, ibis_con, show_errors, yaml_format):
  """
  [GLOBAL] Wrapper on top of [GLOBAL] generate_yaml_config() from the Target Database using the run_id table

  Parameters:
    run_id (str): Run ID from which we need to get the Mappings
    ibis_con (ibis.backends): Target IBIS Connection
    show_errors (bool): If True, includes tables and columns with errors in the output. Default is False.
    yaml_format (bool): If True, return output as YAML string, else List. Default is True

  Returns:
    str: YAML-formatted string containing table and column details.
  """
  # Get the Map ID from Target Database
  df_mapped_tables = ibis_con.table(f"__mapped_tables_{run_id}").to_pandas()
  df_mapped_columns = ibis_con.table(f"__mapped_columns_{run_id}").to_pandas()

  # Call the Wrapper to generate Ouptut
  return generate_yaml_config(df_mapped_tables, df_mapped_columns, show_errors, yaml_format)
#=============================================================================================================
def validate_src_tgt_data(src_con, tgt_con, yaml_config_list, debug: bool=False):
  """
  [GLOBAL] Validate Source & Target Tables based on YAML configuration. It iterates through each table in the
  YAML configurations list, instantiates the ValidateData class, and performs auto data validation.

  Parameters:
      src_con (ibis.backend): Source IBIS Connection
      tgt_con (ibis.backend): Target IBIS Connection
      yaml_config_list (list): A list of YAML configurations, one per Table to be validated
      debug (bool): Whether to print Debug messages or Not

  Returns:
      pd.DataFrame: A DataFrame containing the validation results.
  """
  # Convert to List to Loop
  if isinstance(yaml_config_list, dict):
    yaml_config_list = [ yaml_config_list ]
  elif isinstance(yaml_config_list, str):
    yaml_config_list = yaml.load(yaml_config_list, Loader=yaml.FullLoader)

  # Initiate Final Output DFs
  df_data_validation = pd.DataFrame()

  # Loop Through Tables
  for index, yaml_config in enumerate(yaml_config_list, 1):
    try:
      src_db_table = yaml_config.get('src_db_table', '')
      tgt_db_table = yaml_config.get('tgt_db_table', '')
      log(f"{'='*100}\n{index} of {len(yaml_config_list)} # [Source] {src_db_table} : [Target] {tgt_db_table}")

      # Validate Schema Class Instantiate
      validate_data = ValidateData( src_con=src_con, tgt_con=tgt_con, yaml_config=yaml_config, debug=debug )

      # Auto Data Validation based on params
      df_table_result = validate_data.auto_data_validation()

    # Exception Block
    except Exception as ex:
      # printing stack trace
      log(f'[EXCEPTION] validate_src_tgt_data(): {type(ex).__name__}\n{ex}')
      log(traceback.format_exc())

      # Build an Error Dataframe Row
      error_dict  = { 'batch': 'FULL TABLE', 'comment': f'[EXCEPTION] {type(ex).__name__}\n{ex}',
                      'src_table': src_db_table, 'tgt_table': tgt_db_table, 'keys': yaml_config['src_key_cols'] }
      df_table_result = pd.DataFrame(error_dict)

    # Concatenate the Table Dataframe to Final Dataframe
    df_data_validation = concat_dfs(df_data_validation, df_table_result)
   

  # Dataframe with Data Validation Results
  run_id = str(datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S"))  # Generate a Unique Run ID
  schema_data_validation = OrderedDict({
                              'batch': 'str',
                              'comment': 'str',
                              'src_table': 'str',
                              'src_column': 'str',
                              'tgt_table': 'str',
                              'tgt_column': 'str',
                              'keys': 'str',
                              'src_value': 'str',
                              'tgt_value': 'str',
                              'src_sql': 'str',
                              'tgt_sql': 'str',
                              'alias_column': 'str' })
  df_data_validation = create_tgt_result_table(run_id, tgt_con, '__data_validation', schema_data_validation, df_data_validation)
  # Print the Run ID stored in Database
  log(f"**** [Validation] Run ID: {run_id}")

  # Return Data Validation Results
  return df_data_validation
#+++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++
#+++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++
#+++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++
class ValidateTables:
  def __init__(
      self,
      src_con,
      tgt_con,
      meta_view: dict={},
      src_config: dict={},
      tgt_config: dict={},
      validation_method: str=None,
      detailed_row_limit: int=None,
      batches_threshold: int=None,
      summary_batches: int=None,
      debug: bool=False
      ):
    #-----------------------------------------------------------------------------------------------------------
    # Parameter Validations
    #-----------------------------------------------------------------------------------------------------------
    def __validate_config(config, prefix):
      valid_list = ['tbl_trim_prefix','tbl_trim_suffix','col_trim_prefix','col_trim_suffix','ignore_tbls','ignore_cols','ignore_dtypes']
      for key in valid_list:
        if key not in config:
          config[key] = []
      if not all(key in valid_list for key in config):
        raise Exception(f"Invalid Key in dict:{prefix}_config, must be in {valid_list}")
      for key, value in config.items():
        if not isinstance(value, str) and not isinstance(value, list):
          raise Exception(f"Invalid Type:{type(value)} in dict:{prefix}_config:{key}, must be str, list")
        elif isinstance(value, list) and not all(isinstance(key, str) for key in value):
          raise Exception(f"Invalid Type in dict:{prefix}config:list:{key}, must be str")
        elif isinstance(value, str) == str:
          config[key] = [value]
      return config
    #-----------------------------------------------------------------------------------------------------------
    # Validate Metadata Views
    if meta_view and not all(key in ['source','target'] for key in meta_view):
      raise Exception("Invalid Key in dict:meta_view, must be in ['source','target']")

    # Validate Source & Target Configuration
    src_config = __validate_config(src_config, 'src')
    tgt_config = __validate_config(tgt_config, 'tgt')

    # Validation Method
    if not validation_method:
      validation_method='auto'
    if validation_method and validation_method not in ('detailed', 'summary', 'auto'):
      raise Exception("Invalid value for str:validation_method, must be in ['detailed','summary','auto']")
    #-----------------------------------------------------------------------------------------------------------
    # Run Parameters
    self.run_id = str(datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S"))  # Generate a Unique Run ID
    self.debug = debug                                                      # Debug Messages or Not

    # Main Parameters
    self.src_con = src_con                          # Source Table IBIS Object
    self.tgt_con = tgt_con                          # Target Table IBIS Object
    self.meta_view = meta_view                      # Source Metadata View to Source Table with column Info { "source": [ <"<Source View>"> ], "target": [ <"<Target View>"> ] }
    self.detailed_row_limit = detailed_row_limit    # [Global Level] Detailed  - Number of Rows to Validate in One Shot for Batching, default 100000
    self.batches_threshold = batches_threshold      # [Global Level] Threshold - Number of Detailed Batches possible, beyond which it will be a Summary Validation, default 5
    self.summary_batches = summary_batches          # [Global Level] Summary - Number of Batches to try to split into, default 10
    self.validation_method = validation_method      # Method - Whether Detailed or Summary, default, automatically chosen by logic
    self.src_config = src_config                    # Source Configuration { "tbl_trim_prefix": str, "tbl_trim_suffix": str, "col_trim_prefix": str, "col_trim_suffix": str, "ignore_tbls": [list of <schema>.tables], "ignore_cols": [ list of <table>.columns ] }
    self.tgt_config = tgt_config                    # Target Configuration { "tbl_trim_prefix": str, "tbl_trim_suffix": str, "col_trim_prefix": str, "col_trim_suffix": str, "ignore_tbls": [list of <schema>.tables], "ignore_cols": [ list of <table>.columns ] }

    # Metadata Related Result Variables
    self.src_schema_flag = None                     # Schema present in Source DB or not to differentiate DB->Schema->Table Hierarchy or DB->Table Hierachy
    self.tgt_schema_flag = None                     # Schema present in Target DB or not to differentiate DB->Schema->Table Hierarchy or DB->Table Hierachy
    self.df_mapped_tables = pd.DataFrame()          # Dataframe with Source & Target Table Mapping along with Auto Validation Details
    self.df_mapped_columns = pd.DataFrame()         # Dataframe with Source & Target Column Mapping
  #=============================================================================================================
  def _debug(self, msg):
    """
    [Internal] This method is used to print debug messages if the `debug` flag is set to True.

    Parameters:
      msg (str): The debug message to be printed.
    """
    if self.debug:
      log(f'[DEBUG] [ValidateTables] {msg}')
  #=============================================================================================================
  def _load_mapping_results(self):
    """
    Creates result tables, formats validation dataFrames, and stored results in Target Database

    Returns:
      None: Inplace modification of Global df_mapped_tables & df_mapped_columns Dataframes
    """
    #------------------------------------------------------------------------------------------------------
    # Dataframe with Source & Target Table Mapping along with Auto Validation Details
    schema_mapped_tables = OrderedDict({
                             'src_database': 'str',
                             'src_table': 'str',
                             'tgt_database': 'str',
                             'tgt_table': 'str',
                             'src_row_count': 'Int64',
                             'tgt_row_count': 'Int64',
                             'validation_method': 'str',
                             'detailed_row_limit': 'Int64',
                             'summary_batches': 'Int64',
                             'src_batch_split_key': 'str',
                             'comment': 'str',
                             'col_comments': 'bool'
                             })
    self.df_mapped_tables.loc[self.df_mapped_tables['src_table'].str.startswith('<Unknown Table'), 'src_table'] = None
    self.df_mapped_tables = create_tgt_result_table(self.run_id, self.tgt_con, '__mapped_tables', schema_mapped_tables, self.df_mapped_tables)

    # Dataframe with Source & Target Column Mapping Along with comment
    schema_mapped_columns =  OrderedDict({
                               'src_database': 'str',
                               'src_table': 'str',
                               'src_column': 'str',
                               'src_data_type': 'str',
                               'src_key_flag': 'bool',
                               'tgt_database': 'str',
                               'tgt_table': 'str',
                               'tgt_column': 'str',
                               'tgt_data_type': 'str',
                               'tgt_key_flag': 'bool',
                               'comment': 'str',
                               'tbl_comment': 'str'
                               })
    self.df_mapped_columns.loc[self.df_mapped_columns['src_table'].str.startswith('<Unknown Table'), 'src_table'] = None
    self.df_mapped_columns.loc[self.df_mapped_columns['src_column'].str.startswith('<Unknown Column'), 'src_column'] = None
    self.df_mapped_columns = create_tgt_result_table(self.run_id, self.tgt_con, '__mapped_columns', schema_mapped_columns, self.df_mapped_columns)
  #=============================================================================================================
  def _trim_prefix_suffix(self, names_list_or_dict, config):
    """
    [Internal] Trims a specified prefix and suffix from a list or keys of a dictionary.

    Parameters:
      names_list_or_dict (list or dict): A list of strings representing keys in a dictionary.
      config (dict): Configuration Dictionary
      mode (str): Whether it is Table (tbl_trim_) & Column (col_trim_) configuration

    Returns:
      dict: A dictionary where the keys have had the specified prefix and suffix removed.
    """
    trim_dict = { name:name for name in names_list_or_dict }

    # Get the Prefix and Suffix List
    prefix_list = config.get('prefix', [])
    suffix_list = config.get('suffix', [])

    # Loop Through Prefix List
    for prefix in prefix_list:
      trim_dict = { trim.removeprefix(prefix):name for trim, name in trim_dict.items()}

    # Loop Through Suffix List
    for suffix in suffix_list:
      trim_dict = { trim.removesuffix(suffix):name for trim, name in trim_dict.items()}
    return trim_dict
  #=============================================================================================================
  def _trim_fuzzy_match(self, src_dict, tgt_dict, mode, threshold: int=80):
    """
    [Internal] Performs fuzzy matching between two lists of strings.

    Parameters:
      src_dict (dict): Dict of Lookup strings to search for matches.
      tgt_dict (list): Dict of Lookup strings to be matched against.
      mode (str): Whether it is Table (tbl_trim_) & Column (col_trim_) configuration
      threshold (int, optional): The minimum similarity threshold for a match to be considered valid.

    Returns:
      dict: A dictionary where keys are Lookup strings from tgt_dict and values are their Lookup of
            fuzzy matches from tgt_dict, if the similarity score exceeds the threshold.
    """
    # Remove the Source & Target Prefix & Suffixes
    config = { k.removeprefix(f'{mode}_'):v for k,v in self.src_config.items() if k.startswith(mode) }
    src_trim_dict = self._trim_prefix_suffix(src_dict, config)
    config = { k.removeprefix(f'{mode}_'):v for k,v in self.tgt_config.items() if k.startswith(mode) }
    tgt_trim_dict = self._trim_prefix_suffix(tgt_dict, config)

    # Return if no columns
    tgt_src_match = {}
    if not src_trim_dict:
      return tgt_src_match

    # Fuzzy Match Target Dict in Source Dict
    for tgt_name, tgt_name_full in tgt_trim_dict.items():
        src_match = fuzzy_match.extractOne(tgt_name, src_trim_dict.keys())
        if src_match and src_match[1] > threshold:
            tgt_src_match[tgt_name_full] = src_trim_dict[src_match[0]]
            # Delete the Matched Key so that it does not create duplicate match
            del src_trim_dict[src_match[0]]
    return tgt_src_match
  #=============================================================================================================
  def _df_comment(self, log_comment, src_table, src_columns: list=[]):
    """
    [Internal] Adds comment column in Table/Columns Dataframe's based on source columns passed or not

    Parameters:
      log_comment (str): message to be logged.
      src_table (str): source table
      src_columns (list): list of source table columns, if available adds messages to Columns Dataframe

    Returns:
      None: Inplace modification in Global df_mapped_tables/df_mapped_columns Dataframe
    """
    if src_columns:
      src_columns = src_columns if isinstance(src_columns, dict) else dict.fromkeys(src_columns)
      for src_column, col_comment in src_columns.items():
        self.df_mapped_columns.loc[(self.df_mapped_columns["src_table"] == src_table) & (self.df_mapped_columns["src_column"] == src_column), "comment"] = f"{log_comment}{col_comment if col_comment else ''}"
        log(f"{log_comment} {src_column}: {col_comment if col_comment else ''}")
      self.df_mapped_tables.loc[self.df_mapped_tables["src_table"] == src_table, "col_comments"] = True
    else:
      log(log_comment)
      self.df_mapped_tables.loc[self.df_mapped_tables["src_table"] == src_table, "comment"] = log_comment
      self.df_mapped_columns.loc[self.df_mapped_columns["src_table"] == src_table, "tbl_comment"] = log_comment
  #=============================================================================================================
  def _get_fuzzy_combined_tables_df(self, src_meta_df, tgt_meta_df):
    """
    [Internal] Fuzzy match Source and Target Table List and creates a Full Outer Joined Dataframe

    Parameters:
      src_meta_df (DataFrame): DataFrame containing metadata for source tables.
      tgt_meta_df (DataFrame): DataFrame containing metadata for target tables.

    Returns:
      None: Creation of Global df_mapped_tables Dataframe

    Raises:
      Exception: If duplicate table names are found in either source or target metadata.
    """
    # Check for Duplicated Table Names to validate
    src_tables = src_meta_df.index.get_level_values(-1)
    tgt_tables = tgt_meta_df.index.get_level_values(-1)
    if src_tables.duplicated().any() or tgt_tables.duplicated().any():
      raise Exception(f'Duplicate Table Names | Source : {src_tables[src_tables.duplicated()]} | Target : {tgt_tables[tgt_tables.duplicated()]}')

    # Trim Prefix ad Sufffix and then do a Fuzzy Match on Source & Target Table Names
    self._debug("_get_fuzzy_combined_tables_df(): Calling _trim_fuzzy_match()")
    tgt_src_tbl_match = self._trim_fuzzy_match(src_tables, tgt_tables, 'tbl_trim')

    # Get Source Dataframe with Source Table Name Index
    src_tables = src_meta_df.reset_index()
    if 'schema' in src_tables.columns:
      src_tables['database'] = src_tables['database'] + '.' + src_tables['schema']
      src_tables.drop('schema', axis=1, inplace=True)
    src_tables = src_tables.add_prefix('src_')
    src_tables = src_tables.sort_values(by='src_table').reset_index(drop=True)

    # Get Target Dataframe with Source Table Name Index
    tgt_tables = tgt_meta_df.reset_index()
    if 'schema' in tgt_tables.columns:
      tgt_tables['database'] = tgt_tables['database'] + '.' + tgt_tables['schema']
      tgt_tables.drop('schema', axis=1, inplace=True)
    tgt_tables = tgt_tables.add_prefix('tgt_')
    tgt_tables['src_table'] = tgt_tables['tgt_table'].map(tgt_src_tbl_match.get)
    tgt_tables = tgt_tables.sort_values(by='src_table').reset_index(drop=True)

    # Full Outer Joined Result and Concat to Store structure
    self.df_mapped_tables = pd.merge(src_tables, tgt_tables, on='src_table', how='outer')
    # Fill Nan on src_table to Unknown Table <Index>, as it is the join key with tables
    self.df_mapped_tables['src_table'] = self.df_mapped_tables['src_table'].fillna(self.df_mapped_tables.index.to_series().apply(lambda x: f'<Unknown Table {x}>'))
    self.df_mapped_tables['comment'] = None
    self.df_mapped_tables['col_comments'] = None
  #=============================================================================================================
  def _get_fuzzy_combined_columns_df(self):
    """
    [Internal] Fuzzy match Source and Target Table Column List and creates a Full Outer Joined Dataframe

    Returns:
      None: Creation of Global df_mapped_columns Dataframe
    """
    # Loop through each table one at a time
    for index, table_map in self.df_mapped_tables.iterrows():
      src_database = table_map['src_database'] if not pd.isna(table_map['src_database']) else None
      src_table = table_map['src_table'] if not pd.isna(table_map['src_table']) else None
      tgt_database = table_map['tgt_database'] if not pd.isna(table_map['tgt_database']) else None
      tgt_table = table_map['tgt_table'] if not pd.isna(table_map['tgt_table']) else None

      # Fuzzy Match Source & Target Columns
      sdf_cols = table_map['src_columns'] if isinstance(table_map['src_columns'], dict) else {}
      tdf_cols = table_map['tgt_columns'] if isinstance(table_map['tgt_columns'], dict) else {}
      self._debug(f"_get_fuzzy_combined_columns_df(): Calling _trim_fuzzy_match() for {src_database}.{src_table} : {tgt_database}.{tgt_table}")
      tgt_src_col_match = self._trim_fuzzy_match(sdf_cols, tdf_cols, 'col_trim')

      # Get the Columns Dataframe for Source Table
      sdf_cols = pd.DataFrame([ (k,v['key_flag'],v['data_type'],v['col_ignore']) for k,v in sdf_cols.items() ], columns=['src_column','src_key_flag','src_data_type','src_col_ignore'])

      # Get the Columns Dataframe for Target Table
      tdf_cols = pd.DataFrame([ (k,v['key_flag'],v['data_type'],v['col_ignore']) for k,v in tdf_cols.items() ], columns=['tgt_column','tgt_key_flag','tgt_data_type','tgt_col_ignore'])

      # Get Source Join Columns for Target Dataframe
      tdf_cols["src_column"] = tdf_cols['tgt_column'].map(tgt_src_col_match.get)

      # Get the Table Level Dataframe joined on src_column and enrich Source & Target Details
      df_table_columns = pd.merge(sdf_cols, tdf_cols, on='src_column', how='outer')
      df_table_columns["src_database"], df_table_columns["src_table"], df_table_columns["tgt_database"], df_table_columns["tgt_table"] = src_database, src_table, tgt_database, tgt_table

      # Concat Loop Table Column Level Dataframe to Main Columns Level Dataframe
      self.df_mapped_columns = concat_dfs(self.df_mapped_columns, df_table_columns)
      # Fill Nan on src_column to Unknown Column <Index>, as it is the join key with columns
      self.df_mapped_columns['src_column'] = self.df_mapped_columns['src_column'].fillna(self.df_mapped_columns.index.to_series().apply(lambda x: f'<Unknown Column {x}>'))
      self.df_mapped_columns['tbl_comment'] = None
      self.df_mapped_columns['comment'] = None
  #=============================================================================================================
  def _check_table_column_mappings(self, table_map, df_table_columns):
    """
    [Internal] Check table and column mapping for a table and log error messages to Dataframes.

    Parameters:
      src_table (str): Source Table Name without prefixes
      tgt_table (str): Target Table Name without prefixes
      df_table_columns (pd.DataFrame): A DataFrame containing current table columns information.

    Returns:
      Note: Inplace addition of error messages in Global df_mapped_tables & df_mapped_columns Dataframes
      tuple: A tuple containing
        list: source key columns
        dict: Source to Target Column Mapping
        dict: Error dict during verification
    """
    # Get Source and Targte Table
    src_table = table_map['src_table'] if not pd.isna(table_map['src_table']) else None
    src_tbl_ignore = table_map['src_tbl_ignore'] if not pd.isna(table_map['src_tbl_ignore']) else None
    tgt_table = table_map['tgt_table'] if not pd.isna(table_map['tgt_table']) else None
    tgt_tbl_ignore = table_map['tgt_tbl_ignore'] if not pd.isna(table_map['tgt_tbl_ignore']) else None

    # Set an Error Dict to Return for Error, Ignore
    ignore_validation_dict = { 'src_table': src_table, 'validation_method': 'ignore' }
    err_validation_dict = { 'src_table': src_table, 'validation_method': 'error' }

    # Log Ignored Tables
    if src_tbl_ignore or tgt_tbl_ignore:
      self._df_comment(f"[IGNORE] {'Source '+src_tbl_ignore if src_tbl_ignore else ''}{'Target '+tgt_tbl_ignore if tgt_tbl_ignore else ''}", src_table)
      return (None, None, ignore_validation_dict)

    # Log Non Matching Tables
    if src_table.startswith('<Unknown Table') or pd.isnull(tgt_table):
      self._df_comment('[ERROR] Source & Target Table Not Matching', src_table)
      return (None, None, err_validation_dict)

    # Log Ignored Columns & Keep only Valid Columns
    ignored_indexes = df_table_columns[['src_col_ignore','tgt_col_ignore']].notnull().any(axis=1)
    ignored_cols = df_table_columns.loc[ignored_indexes, ['src_column','src_col_ignore','tgt_col_ignore']].set_index('src_column').to_dict('index')
    ignored_cols = { k:f"{'Source '+v['src_col_ignore'] if not pd.isna(v['src_col_ignore']) else ''}{'Target '+v['tgt_col_ignore'] if not pd.isna(v['tgt_col_ignore']) else ''}"
                     for k,v in ignored_cols.items() if not pd.isna(v['src_col_ignore']) or not pd.isna(v['tgt_col_ignore']) }
    if ignored_cols:
      self._df_comment('[IGNORE] ', src_table, ignored_cols)
    df_table_columns.drop(df_table_columns[ignored_indexes].index, inplace=True)

    # Log Non Matching Columns & Keep only Matching Columns
    non_matching_indexes = df_table_columns[['src_column','src_data_type','src_key_flag','tgt_column','tgt_data_type','tgt_key_flag']].isnull().any(axis=1)
    non_matching_cols = df_table_columns[non_matching_indexes]['src_column'].tolist()
    if non_matching_cols:
      self._df_comment('[WARNING] Source & Target Column Not Matching', src_table, non_matching_cols)
    df_table_columns.drop(df_table_columns[non_matching_indexes].index, inplace=True)

    # Get the Source Key Column List & Source Target Matched Columns
    src_key_cols = df_table_columns.loc[df_table_columns['src_key_flag'] == True]['src_column'].to_list()
    src_matched_cols = df_table_columns.set_index('src_column')['tgt_column'].to_dict()

    # Log if Primary Key Column is missing in Source Table
    if not src_key_cols:
      self._df_comment('[ERROR] Primary Key missing in Source Table', src_table)
      return (None, None, err_validation_dict)
    log(f"[INFO] Source Primary Key : {src_key_cols}")

    # Log if all Source Key Columns are not in the Source Matching Set
    non_matching_cols = set(src_key_cols) - set(df_table_columns['src_column'])
    if non_matching_cols:
      self._df_comment(f'[ERROR] Source Key Columns are not matching: {non_matching_cols}', src_table)
      return (None, None, err_validation_dict)

    # Return Values with No Error
    return (src_key_cols, src_matched_cols, {})
  #=============================================================================================================
  def _get_auto_validation_dict(self, src_db_table, tgt_db_table, src_key_cols, src_matched_cols):
    """
    [Internal] Retrieves the auto validation dictionary by instantiating the ValidateData class.

    Parameters:
        src_db_table (list): A list containing source database, schema(if available), table
        tgt_db_table (list): A list containing target database, schema(if available), table
        src_key_cols (list): A list of primary key columns in the source table.
        src_matched_cols (dict): A dictionary mapping source columns to their corresponding target columns.

    Returns:
        dict: Validation dictionary containing validation details.
    """
    try:
      # Get the Source Table Name
      src_table = src_db_table.split('.')[-1]

      # Validate Schema Class Instantiate
      self._debug("_get_auto_validation_dict(): Initiating Class ValidateData")
      yaml_config = { 'src_db_table': src_db_table,
                      'tgt_db_table': tgt_db_table,
                      'src_key_cols': src_key_cols,
                      'src_matched_cols': src_matched_cols }
      validate_data = ValidateData( src_con=self.src_con, tgt_con=self.tgt_con, yaml_config=yaml_config, debug=self.debug )

      # Get the Validation Dict
      self._debug("_get_auto_validation_dict(): Calling validate_data.set_validation_method()")
      validation_dict = validate_data.set_validation_method( detailed_row_limit=self.detailed_row_limit,
                                                             batches_threshold=self.batches_threshold,
                                                             summary_batches=self.summary_batches,
                                                             validation_method=self.validation_method,
                                                             src_batch_split_key=None,
                                                             get_splits=False )

    # Exception Block
    except Exception as ex:
      validation_dict = { 'validation_method': 'exception' }
      self._df_comment(f'[EXCEPTION] _get_auto_validation_dict(): {type(ex).__name__}', src_table)
      # printing stack trace
      log(traceback.format_exc())

    # Return validation_dict
    validation_dict['src_table'] = src_table
    return validation_dict
  #=============================================================================================================
  def _analyze_table_mapping(self, determine_validation_method: bool=False):
    """
    [Internal] For each table, checks the table & column mappings and Adds the auto validation method

    Paramters:
      determine_validation_method (bool): if True, instantiates ValidateData Class for finding validation method

    Returns:
      None: Inplace addition of messages & method in Global df_mapped_tables & df_mapped_columns Dataframes
    """
    # Loop Append Validation List & Error List
    validation_list = []

    # Loop through Combined Tables
    for index, table_map in self.df_mapped_tables.iterrows():
      src_database = table_map['src_database'] if not pd.isna(table_map['src_database']) else None
      src_table = table_map['src_table'] if not pd.isna(table_map['src_table']) else None
      tgt_database = table_map['tgt_database'] if not pd.isna(table_map['tgt_database']) else None
      tgt_table = table_map['tgt_table'] if not pd.isna(table_map['tgt_table']) else None

      log(f"{'='*100}\n{index+1} of {len(self.df_mapped_tables)} # [Source] {src_database}.{src_table} : [Target] {tgt_database}.{tgt_table}")

      # Get Column Details Dataframe
      df_table_columns = self.df_mapped_columns.loc[self.df_mapped_columns['src_table'] == src_table].copy(deep=True)

      # Validate the Table & Column Matched Information and Extract Params
      self._debug("_analyze_table_mapping(): Calling _check_table_column_mappings()")
      src_key_cols, src_matched_cols, validation_dict = self._check_table_column_mappings(table_map, df_table_columns)

      # If no Errors, get the Validation Dict
      if not validation_dict:
        if determine_validation_method:
          src_db_table = f"{src_database}.{src_table}"
          tgt_db_table = f"{tgt_database}.{tgt_table}"
          self._debug("_analyze_table_mapping(): Calling _get_auto_validation_dict()")
          validation_dict = self._get_auto_validation_dict(src_db_table, tgt_db_table, src_key_cols, src_matched_cols)
        # determine_validation_method False
        else:
          validation_dict = { 'validation_method': self.validation_method, 'src_table': src_table }

      # Append the Validation Dict to Validation List
      validation_list.append(validation_dict)

    # Merged the Dataframe Result to Mapped Tables Dataframe
    validation_df = pd.DataFrame.from_records(validation_list)
    self.df_mapped_tables = pd.merge(self.df_mapped_tables, validation_df, on='src_table', how='left')
  #=============================================================================================================
  def generate_table_column_mappings(self, determine_validation_method: bool=True):
    """
    Main Method do Analzye the Source & Target Database Table Schema
      1. Get Filtered Metadata from Source & Target Views compiled using the tool
      2. Fuzzy Match and store Source to Target Fully Outer Joined Table Mapping in Global df_mapped_tables
      3. Fuzzy Match and store Source to Target Fully Outer Joined Column Mapping in Global df_mapped_columns
      4. Analzye Table and Column Mappings and Adds relvant error messages and Auto validation method
      5. Store the Results in Target Database [run_id] suffixed tables : __mapped_columns_ and __mapped_columns_

    Paramters:
      determine_validation_method (bool): if True, instantiates ValidateData Class for finding validation method

    Returns:
      None: Inplace modification of Global Variables
    """
    # Get Metadata Dataframe & schema Flag
    self._debug("generate_table_column_mappings(): Calling get_metadata_df() for Source")
    src_meta_df, self.src_schema_flag = get_metadata_df(self.src_con, self.src_config, self.meta_view.get('source'))
    self._debug("generate_table_column_mappings(): Calling get_metadata_df() for Target")
    tgt_meta_df, self.tgt_schema_flag = get_metadata_df(self.tgt_con, self.tgt_config,  self.meta_view.get('target'))

    # Get the Fuzzy Matched Combined Tables Dataframe
    self._debug("generate_table_column_mappings(): Calling _get_fuzzy_combined_tables_df()")
    self._get_fuzzy_combined_tables_df(src_meta_df, tgt_meta_df)

    # Find the Fuzzy Matched Combined Table Columns Dataframe
    self._debug("generate_table_column_mappings(): Calling _get_fuzzy_combined_columns_df()")
    self._get_fuzzy_combined_columns_df()

    # Remove the Column Info Dictionary from Tables Dataframe
    self.df_mapped_tables.drop(['src_columns','tgt_columns'], axis=1, inplace=True)

    # Check the Mappings & Add Validation Information
    self._debug("generate_table_column_mappings(): Calling _analyze_table_mapping()")
    self._analyze_table_mapping(determine_validation_method)

    # Remove the Ignore Columns Info from Tables Dataframe after Logging errors
    self.df_mapped_tables.drop(['src_tbl_ignore','tgt_tbl_ignore'], axis=1, inplace=True)
    self.df_mapped_columns.drop(['src_col_ignore','tgt_col_ignore'], axis=1, inplace=True)

    # Load the Validation Results to Target Database
    self._debug("generate_table_column_mappings(): Calling _load_mapping_results()")
    self._load_mapping_results()

    # Print the Run ID stored in Database
    log(f"**** [Mappings] Run ID: {self.run_id}")
  #=============================================================================================================
  def generate_yaml_config(self, show_errors, yaml_format):
    """
    Wrapper on top of [GLOBAL] generate_yaml_config() from Class Variables

    Parameters:
      show_errors (bool): If True, includes tables and columns with errors in the output. Default is False.
      yaml_format (bool): If True, return output as YAML string, else List. Default is True

    Returns:
      str: YAML-formatted string containing table and column details.
    """
    # Call the Wrapper to generate Ouptut
    return generate_yaml_config(self.df_mapped_tables, self.df_mapped_columns, show_errors, yaml_format)
#+++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++
#+++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++
#+++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++
class ValidateData:
  #=============================================================================================================
  # Initialize the Classes
  def __init__(
    self,
    src_con,
    tgt_con,
    yaml_config: dict={},
    debug: bool=False
    ) -> None:

    # Store Input Params
    self.debug = debug                          # Debug Messages or Not

    # Define Variables for Schema Comparison
    self.src_matched_cols = OrderedDict()       # Source to Target Matching Column Lookup { "<Source Column>" : "<Target Column>" }
    self.alias_keys = []                        # List of Alias Keys in Source & Target [ "<Alias Key1>", "<Alias Key2>" ]

    # Source and Target Comparison
    self.source = None                          # Source Table IBIS Object
    self.src_db_table = None                    # Source Table Name
    self.src_alias_cols = OrderedDict()         # Alias to Source Matching Column Lookup { "<Alias>" : "<Source Column>" }
    self.src_key_cols = []                      # Source Primary Key Columns : [ "<Key1>", "<Key2", .. ]
    self.target = None                          # Target Table IBIS Object
    self.tgt_db_table = None                    # Target Table Name
    self.tgt_alias_cols = OrderedDict()         # Alias to Target Matching Column Lookup { "<Alias>" : "<Target Column>" }
    self.tgt_key_cols = []                      # Target Primary Key Columns : [ "<Key1>", "<Key2", .. ]

    # Variables Determining Validation Method
    self.validation_method = None
    self.detailed_row_limit = None
    self.batches_threshold = None
    self.summary_batches = None

    # DB Counts for determining Validation Method
    self.src_row_count = None
    self.tgt_row_count = None

    # Variables Calculated during Validation Method
    self.approx_batch_count = None
    self.approx_split_size = None
    self.alias_batch_split_key = None
    self.src_batch_split_key = None
    self.tgt_batch_split_key = None
    self.batch_split_query = None
    self.batch_splits = {}

    # Define Variables for Detailed Validation
    self.src_dtypes = None
    self.tgt_dtypes = None
    self.src_key_df_types = OrderedDict()
    self.tgt_key_df_types = OrderedDict()

    # Debug Dataframes
    self.debug_src_df = pd.DataFrame()
    self.debug_tgt_df = pd.DataFrame()

    # Validate the YAML Configuration
    self._validate_and_set_config(src_con, tgt_con, yaml_config)
  #=============================================================================================================
  def _validate_and_set_config(self, src_con, tgt_con, yaml_config):
    """
    [Internal] Validate configuration parameters and set attributes accordingly.

    Parameters:
      src_con: Source database connection object.
      tgt_con: Target database connection object.
      yaml_config: YAML configuration dictionary.

    Returns:
      None: Assings the Global Variables

    Raises:
        Exception: If any required configuration parameter is missing or if validation fails.
    """
    if isinstance(yaml_config, str):
      yaml_config = yaml.load(yaml_config, Loader=yaml.FullLoader)

    if not isinstance(yaml_config, dict):
      raise Exception("Invalid configration parameter - yaml_config: dict")

    # Table Config
    self.src_db_table = yaml_config.get('src_db_table', '')
    self.tgt_db_table = yaml_config.get('tgt_db_table', '')
    self.src_key_cols = yaml_config.get('src_key_cols', [])
    self.src_matched_cols = OrderedDict(yaml_config.get('src_matched_cols', {}))

    log(f"  +++ ValidateData Class - [Source] {self.src_db_table} : [Target] {self.tgt_db_table}")
    log(f"     *** [Source Keys] : {self.src_key_cols}")
    for src_col, tgt_col in self.src_matched_cols.items():
      log(f"         [Mapping] {src_col} : {tgt_col}")

    # Get Run Config
    self.validation_method = yaml_config.get('validation_method')
    self.detailed_row_limit = yaml_config.get('detailed_row_limit')
    self.summary_batches = yaml_config.get('summary_batches')
    self.src_batch_split_key = yaml_config.get('src_batch_split_key')

    #------------------------------
    # Parameter Validations
    #------------------------------
    if not self.src_db_table:
      raise Exception("Missing config - src_db_table: str")
    if not self.tgt_db_table:
      raise Exception("Missing config - tgt_db_table: str")
    if not self.src_key_cols:
      raise Exception("Missing config - src_key_cols: list")
    if not self.src_matched_cols:
      raise Exception("Missing config - src_matched_cols: OrderedDict()")

    # Read Source Table
    self._debug("_validate_and_set_config(): Calling get_ibis_table() for Source")
    self.source = get_ibis_table(src_con, self.src_db_table, self.src_matched_cols.keys())

    # Read Target Table
    self._debug("_validate_and_set_config(): Calling get_ibis_table() for Target")
    self.target = get_ibis_table(tgt_con, self.tgt_db_table, self.src_matched_cols.values())

    # Check if Source and Target Alias Columns Match
    if self.source.columns != self.target.columns:
      raise Exception(f"Source & Target columns not matching - {len(self.source.columns)} : {len(self.target.columns)}")

    # Check if all Keys are present in Source Columns
    if not all(col in self.src_matched_cols.keys() for col in self.src_key_cols):
      raise Exception("Key columns in list:src_key_cols not present in list:src_matched_cols.keys()")

    #------------------------------
    # Enrich the Additional Columns
    #------------------------------
    # Source and Target Alias Dictionary & Alias Key List
    for idx, (src_col, tgt_col) in enumerate(self.src_matched_cols.items()):
      alias_col = self.source.columns[idx]
      self.src_alias_cols[alias_col] = src_col
      self.tgt_alias_cols[alias_col] = tgt_col
      if src_col in self.src_key_cols:
        self.alias_keys.append(alias_col)
        self.tgt_key_cols.append(tgt_col)
  #=============================================================================================================
  def _debug(self, msg):
    """
    [Internal] This method is used to print debug messages if the `debug` flag is set to True.

    Parameters:
      msg (str): The debug message to be printed.
    """
    if self.debug:
      log(f'[DEBUG] [ValidateTables] {msg}')
  #=============================================================================================================
  def _enrich_keys_info(self, df :pd.DataFrame):
    """
    [Internal] Enrich DataFrame with key columns for special cases.

    Parameters:
      df (pandas.DataFrame): DataFrame to be enriched.

    Returns:
      None: Inplace modification of Input df Dataframe
    """
    # Enrich Source and Target Key Column Info
    df["src_column"] = ','.join(self.src_key_cols)
    df["tgt_column"] = ','.join(self.tgt_key_cols)
  #=============================================================================================================
  def _enrich_key_sql(self, df :pd.DataFrame, split :dict=None):
    """
    [Internal] Enrich DataFrame with key SQL used for debugging

    Parameters:
      df (pandas.DataFrame): DataFrame to be enriched.
      split (dict, optional): Dictionary containing split information. Defaults to None.

    Returns:
      None: Inplace modification of Input df Dataframe
    """
    #------------------------------------------------------------------------------------------------------
    # Local Lambda Function to Build Source SQL
    def __build_condition(keys, alias_cols, alias_key_df_types):
      # Convert to tuple
      if not type(keys) is tuple:
        keys = (keys,)
      cond = []
      for i, (alias_col, kdtype) in enumerate(alias_key_df_types.items()):
        key_col = alias_cols[alias_col]
        #smks delimter according to DB
        # Numeric
        if is_numeric_dtype(kdtype):
          cond.append(f"{key_col} = {keys[i]}")
        # Boolean
        elif is_bool_dtype(kdtype):
          if keys[i]:
            cond.append(f"{key_col} IS TRUE'")
          else:
            cond.append(f"{key_col} IS FALSE'")
        # String
        elif is_string_dtype(kdtype):
          cond.append(f"{key_col} = '{keys[i]}'")
        # Date
        elif is_datetime64_any_dtype(kdtype):
          cond.append(f"{key_col} = '{keys[i]}'")
        # Other
        else:
          cond.append(f"# {key_col} = '{keys[i]}'")
      # Return condition
      return ' WHERE ' + ' AND '.join(cond)
    #------------------------------------------------------------------------------------------------------
    # Enrich Source SQL and Target SQL for Detailed Validation
    if self.validation_method == 'detailed':
      src_key_df_types = { k:v for k,v in self.src_dtypes.items() if k in self.alias_keys }
      df["src_sql"] = df["keys"].apply(lambda k: __build_condition(k, self.src_alias_cols, src_key_df_types))
      tgt_key_df_types = { k:v for k,v in self.tgt_dtypes.items() if k in self.alias_keys }
      df["tgt_sql"] = df["keys"].apply(lambda k: __build_condition(k, self.tgt_alias_cols, tgt_key_df_types))
      df["src_sql"] = 'SELECT ' + ', '.join([ f'{v} AS {k}' for k,v in self.src_alias_cols.items()]) + df["src_column"] + f' FROM {self.src_db_table}' + df["src_sql"]
      df["tgt_sql"] = 'SELECT ' + ', '.join([ f'{v} AS {k}' for k,v in self.tgt_alias_cols.items()]) + df["tgt_column"] + f' FROM {self.tgt_db_table}' + df["tgt_sql"]

    # Enrich Source SQL and Target SQL for Summary Batch Validation
    elif self.validation_method == 'summary':
      # Get the SQL Where Batch Split
      src_where=''
      tgt_where=''
      if split:
        src_where = f" WHERE {self.src_batch_split_key} BETWEEN {split['lower_limit']} AND {split['lower_limit']}"
        tgt_where = f" WHERE {self.tgt_batch_split_key} BETWEEN {split['lower_limit']} AND {split['lower_limit']}"
      df["src_sql"] = 'SELECT ' + df["src_column"] + f' FROM {self.src_db_table}{src_where}'
      df["tgt_sql"] = 'SELECT ' + df["tgt_column"] + f' FROM {self.tgt_db_table}{tgt_where}'
  #=============================================================================================================
  def _enrich_column_info(self, df :pd.DataFrame):
    """
    [Internal] Enrich DataFrame with actual target columns and metric used(summary) from alias_column

    Parameters:
      df (pandas.DataFrame): DataFrame to be enriched.

    Returns:
      None: Inplace modification of Input df Dataframe
    """
    # Enrich Target Columns
    df["src_column"] = df["alias_column"].apply(lambda A: self.src_alias_cols[A])
    df["tgt_column"] = df["alias_column"].apply(lambda A: self.tgt_alias_cols[A])

    # If Summary, get the Metric as well
    if self.validation_method == 'summary':
      if df.empty:
        df["src_column"] = None
        df["tgt_column"] = None
      else:
        df["src_column"] = df[["src_column", "metric"]].apply(lambda x: x[1].replace(':col:', x[0]), axis=1)
        df["tgt_column"] = df[["tgt_column", "metric"]].apply(lambda x: x[1].replace(':col:', x[0]), axis=1)
  #=============================================================================================================
  def _convert_and_match_dtypes(self, src_df :pd.DataFrame, tgt_df :pd.DataFrame, summary_mode: bool=False):
    """
    Convert and match data types between source and target DataFrames.

    Parameters:
      src_df (pd.DataFrame): Source DataFrame.
      tgt_df (pd.DataFrame): Target DataFrame.
      summary_mode (bool): Flag indicating whether to operate in summary mode (default is False).

    Returns:
        tuple: (src_df, tgt_df) Return is needed as convert_dtypes is removing inplace modification
    """
    # Match Datatypes with Source Column Order
    if summary_mode:
      alias_query_cols = []
      for alias_col in self.src_alias_cols.keys():
        alias_query_cols.extend([ f'_unq_{alias_col}', f'_min_{alias_col}', f'_max_{alias_col}' ])
    else:
      alias_query_cols = self.src_alias_cols.keys()

    # smks : UUID type to String
    src_df = src_df.convert_dtypes(infer_objects=True)
    tgt_df = tgt_df.convert_dtypes(infer_objects=True)

    for alias_col in alias_query_cols:
      src_dtype = src_df[alias_col].dtype
      tgt_dtype = tgt_df[alias_col].dtype
      # smks : FutureWarning: Using .astype to convert from timezone-aware dtype to timezone-naive dtype is deprecated and will raise in a future version.  Use obj.tz_localize(None) or obj.tz_convert('UTC').tz_localize(None) instead
      if is_datetime64_any_dtype(src_dtype) or is_datetime64_any_dtype(tgt_dtype):
        src_timezone = src_dtype.tz if hasattr(src_dtype, "tz") else None
        tgt_timezone = tgt_dtype.tz if hasattr(tgt_dtype, "tz") else None
        if not src_timezone and tgt_timezone:
          self._debug(f"    + Adding Timezone to Source `{alias_col}` from Target: '{tgt_timezone}'")
          src_df[alias_col] = src_df[alias_col].dt.tz_localize(tgt_timezone)
        elif src_timezone and not tgt_timezone:
          self._debug(f"    + Adding Timezone to Target `{alias_col}` from Source: '{src_timezone}'")
          tgt_df[alias_col] = tgt_df[alias_col].dt.tz_localize(src_timezone)

      # Check the Dtypes and Convert
      if src_dtype != tgt_dtype:
        if tgt_dtype == 'object':
          self._debug(f"  * Converting Target `{alias_col}` datatype from [{tgt_dtype}] to [{src_dtype}] in Source")
          tgt_df[alias_col] = tgt_df[alias_col].astype(src_dtype)
        else:
          self._debug(f"  * Converting Source `{alias_col}` datatype from [{src_dtype}] to [{tgt_dtype}] in Target")
          src_df[alias_col] = src_df[alias_col].astype(tgt_dtype)

    # Get the Final Datatypes
    self.src_dtypes = src_df.dtypes
    self.tgt_dtypes = tgt_df.dtypes

    # Note: Return is needed as convert_dtypes is removing inplace modification
    return src_df, tgt_df
  #=============================================================================================================
  def _detailed_match_df_keys(self, src_df :pd.DataFrame, tgt_df :pd.DataFrame):
    """
    [Internal] Match rows on keys before comparing for detailed validation.

    Parameters:
      src_df (pandas.DataFrame): DataFrame containing source data.
      tgt_df (pandas.DataFrame): DataFrame containing target data.

    Returns:
      tuple: A tuple containing the matched source DataFrame, matched target DataFrame, and unmatched DataFrame.
    """
    if self.debug:
      self.debug_src_df = src_df.copy(deep=True)
      self.debug_tgt_df = tgt_df.copy(deep=True)

    # Match & Convert the Source and Target DataFrame DataTypes
    self._debug("_detailed_match_df_keys(): Calling _convert_and_match_dtypes()")
    src_df, tgt_df = self._convert_and_match_dtypes(src_df, tgt_df)

    # Reset Index to Primary Keys to do comparison
    sdf_indexed = src_df.set_index(self.alias_keys)
    tdf_indexed = tgt_df.set_index(self.alias_keys)

    # Find the Key Counts Merged Dataframe
    df_key_cnts = pd.merge(sdf_indexed.index.value_counts().rename("src_value"),
                           tdf_indexed.index.value_counts().rename("tgt_value"),
                           how='outer', left_index=True, right_index=True).fillna(0).astype(int)

    # Differentiate the Source Only, Target Only, Duplicates & Matched Keys
    df_key_cnts.loc[df_key_cnts["tgt_value"]==0, "comment"] = "Row: Source Only Keys"
    df_key_cnts.loc[df_key_cnts["src_value"]==0, "comment"] = "Row: Target Only Keys"
    df_key_cnts.loc[(df_key_cnts["src_value"] >1) | (df_key_cnts["tgt_value"] >1), "comment"] = "Row: Duplicate Keys"
    matched_keys = pd.Series(df_key_cnts[(df_key_cnts["src_value"]==1) & (df_key_cnts["tgt_value"]==1)].index.values)

    # Get the Unmatched Dataframe
    df_unmatched_rows = df_key_cnts[~df_key_cnts.index.isin(matched_keys)].reset_index().rename(columns={'index':'keys'}).sort_index()

    # Match the Source and Target Dataframe to Match
    sdf_match = sdf_indexed.loc[sdf_indexed.index.isin(matched_keys)].sort_index()
    tdf_match = tdf_indexed.loc[tdf_indexed.index.isin(matched_keys)].sort_index()

    # Enrich the DataFrames
    self._debug("_detailed_match_df_keys(): Calling _enrich_keys_info()")
    self._enrich_keys_info(df_unmatched_rows)
    self._debug("_detailed_match_df_keys(): Calling _enrich_key_sql()")
    self._enrich_key_sql(df_unmatched_rows)

    # Return Matched DFs & Unmatched Dataframe
    return (sdf_match, tdf_match, df_unmatched_rows)
  #=============================================================================================================
  def _detailed_compare_matched_dfs(self, sdf_match :pd.DataFrame, tdf_match :pd.DataFrame):
    """
    [Internal] Compare matching DataFrames for detailed validation. Check below link for Reference
    https://stackoverflow.com/questions/17095101/compare-two-Dataframes-and-output-their-differences-side-by-side

    Parameters:
      sdf_match (pandas.DataFrame): DataFrame containing source data matched.
      tdf_match (pandas.DataFrame): DataFrame containing target data matched.

    Returns:
      pandas.DataFrame: DataFrame containing the changed rows.
    """
    # Compare the DataFrame
    diff_mask = (sdf_match != tdf_match) & ~(sdf_match.isnull() & tdf_match.isnull())
    ne_stacked = diff_mask.stack()
    diff_locations = np.where(diff_mask)
    changed = ne_stacked[ne_stacked]
    changed.index.names = self.alias_keys + ["alias_column"]
    src_changes = sdf_match.values[diff_locations]
    tgt_changes = tdf_match.values[diff_locations]

    # Build the DataFrame
    changed_column = changed.index.get_level_values(-1)
    changed_keys = changed.index.droplevel(-1).values
    df_changed_rows = pd.DataFrame({ "keys": changed_keys, "alias_column": changed_column, "src_value": src_changes, "tgt_value": tgt_changes })
    self._debug("_detailed_compare_matched_dfs(): Calling _enrich_column_info()")
    self._enrich_column_info(df_changed_rows)
    self._debug("_detailed_compare_matched_dfs(): Calling _enrich_key_sql()")
    self._enrich_key_sql(df_changed_rows)
    df_changed_rows["comment"] = "Row: Column Diff"

    # Return Changed rows Dataframe
    return df_changed_rows
  #=============================================================================================================
  def _df_detailed_comparison(self, src_df :pd.DataFrame, tgt_df :pd.DataFrame, split :dict=None):
    """
    [Internal] Perform detailed DataFrame comparison of rows by primary key.

    Parameters:
      src_df (pandas.DataFrame): DataFrame containing source data.
      tgt_df (pandas.DataFrame): DataFrame containing target data.
      split (dict): Dictionary containing split details. Default is None.

    Returns:
      pandas.DataFrame: DataFrame containing the detailed comparison results.
    """
    # Match the DataFrame and Get the Unmatched Dataframe
    self._debug("_df_detailed_comparison(): Calling _detailed_match_df_keys()")
    sdf_match, tdf_match, df_unmatched_rows = self._detailed_match_df_keys(src_df, tgt_df)

    # Get the Comparison Dataframe
    self._debug("_df_detailed_comparison(): Calling _detailed_compare_matched_dfs()")
    df_changed_rows = self._detailed_compare_matched_dfs(sdf_match, tdf_match)

    # Build the Consolidated Dataframe
    df_result = concat_dfs(df_unmatched_rows, df_changed_rows)
    df_result["src_table"] = self.src_db_table
    df_result["tgt_table"] = self.tgt_db_table
    if split:
      df_result["batch"] = f"""BATCH {split['batch']}: ("{self.src_batch_split_key}","{self.tgt_batch_split_key}") BETWEEN {split['lower_limit']} AND {split['lower_limit']}"""
    else:
      df_result["batch"] = "FULL TABLE"

    # Return Result Dataframe with order
    df_result = df_result[[ "batch", "comment", "src_table", "src_column", "tgt_table", "tgt_column", "keys", "src_value", "tgt_value", "src_sql", "tgt_sql", "alias_column" ]]
    return df_result
  #=============================================================================================================
  def _summary_match_df_transform(self, src_df :pd.DataFrame, tgt_df :pd.DataFrame):
    """
    [Internal] Transform to a matching DataFrame for summary validation.

    Parameters:
      src_df (pandas.DataFrame): DataFrame containing source data.
      tgt_df (pandas.DataFrame): DataFrame containing target data.

    Returns:
      tuple: A tuple containing the transformed source DataFrame and the transformed target DataFrame.
    """
    #------------------------------------------------------------------------------------------------------
    # Local Function to Split Combined Column Name into Column & Metric
    def __split_column_name(s):
      splits = s['alias_column'].split('_')
      metric = splits[1]
      alias_column = '_'.join(splits[2:])
      if metric == 'unq':
        metric = 'COUNT(DISTINCT :col:)'
      elif metric == 'max':
        metric = 'MAX(:col:)'
      elif metric == 'min':
        metric = 'MIN(:col:)'
      s['alias_column'] = alias_column
      s['metric'] = metric
      return s
    #------------------------------------------------------------------------------------------------------
    # Match & Convert the Source and Target DataFrame DataTypes
    if self.debug:
      self.debug_src_df = src_df.copy(deep=True)
      self.debug_tgt_df = tgt_df.copy(deep=True)

    self._debug("_summary_match_df_transform(): Calling _convert_and_match_dtypes()")
    src_df, tgt_df = self._convert_and_match_dtypes(src_df, tgt_df, summary_mode=True)

    # Melt the Dataframe to get as seperate columns
    sdf_match = src_df.melt(var_name='alias_column', value_name='src_value')
    tdf_match = tgt_df.melt(var_name='alias_column', value_name='tgt_value')

    # Split the Combined Column into column and metric
    sdf_match = sdf_match.apply(__split_column_name, axis=1)
    tdf_match = tdf_match.apply(__split_column_name, axis=1)

    # Reset Index to Metric & Column for Dataframe comparison
    sdf_match = sdf_match.set_index(['metric', 'alias_column']).sort_index()
    tdf_match = tdf_match.set_index(['metric', 'alias_column']).sort_index()

    # Return the matched DFs
    return (sdf_match, tdf_match)
  #=============================================================================================================
  def _df_summary_comparison(self, src_df :pd.DataFrame, tgt_df :pd.DataFrame, split=None):
    """
    [Internal] Perform Summary DataFrame comparison of COUNT DISTINCT, MAX & MIN values.

    Parameters:
      src_df (pandas.DataFrame): DataFrame containing source data.
      tgt_df (pandas.DataFrame): DataFrame containing target data.
      split (dict): Dictionary containing split details. Default is None.

    Returns:
      pandas.DataFrame: DataFrame containing the comparison results.
    """
    # Transform and Get a Matched Dataframe for comparison
    self._debug("_df_summary_comparison(): Calling _summary_match_df_transform()")
    sdf_match, tdf_match = self._summary_match_df_transform(src_df, tgt_df)

    # Combined the DFs & Find Differences
    df_result = sdf_match.join(tdf_match)
    df_result = df_result[df_result['src_value']!=df_result['tgt_value']].reset_index()

    # Build the Consolidated Dataframe
    self._debug("_df_summary_comparison(): Calling _enrich_column_info()")
    self._enrich_column_info(df_result)
    self._debug("_df_summary_comparison(): Calling _enrich_key_sql()")
    self._enrich_key_sql(df_result, split)
    df_result["comment"] = "Summary Metric: Column Diff"
    if split:
      df_result["batch"] = f"""BATCH {split['batch']}: ("{self.src_batch_split_key}","{self.tgt_batch_split_key}") BETWEEN {split['lower_limit']} AND {split['lower_limit']}"""
    else:
      df_result["batch"] = "FULL TABLE"
    df_result["src_table"] = self.src_db_table
    df_result["tgt_table"] = self.tgt_db_table
    df_result["keys"] = None

    # Return Result Dataframe with order
    df_result = df_result[[ "batch", "comment", "src_table", "src_column", "tgt_table", "tgt_column", "keys", "src_value", "tgt_value", "src_sql", "tgt_sql", "alias_column" ]]
    return df_result
  #=============================================================================================================
  def _get_table_counts_df(self):
    """
    [Internal] Get the DataFrame containing table counts validation summary.

    Returns:
      pandas.DataFrame: DataFrame containing table counts validation summary.
    """
    # Build the Table Count Dataframe
    df_table_summary = pd.DataFrame({ 'batch': ['FULL TABLE'],
                                      'comment': [None],
                                      'src_table': [self.src_db_table], 'src_column': [None],
                                      'tgt_table': [self.tgt_db_table], 'tgt_column': [None],
                                      'alias_column': [None], 'keys': [None], 'src_value': [self.src_row_count], 'tgt_value': [self.tgt_row_count],
                                      'src_sql': [f"SELECT COUNT(*) FROM {self.src_db_table}"], 'tgt_sql': [f"SELECT COUNT(*) FROM {self.tgt_db_table}"] })

    # Check if any Errors
    if self.validation_method == 'skip':
      df_table_summary["comment"] = '[ERROR] No Data in Source'

    # Check if Source & Target count is different
    elif self.src_row_count != self.tgt_row_count:
      df_table_summary["comment"] = "[WARNING] Count Mismatch"

    # Row Counts Match
    else:
      df_table_summary["comment"] = f"[SUCCESS] Counts Match"

    # Return Table Count Dataframe
    return df_table_summary
  #=============================================================================================================
  def _get_batch_splits(self):
    """
    [Internal] Get the dictionary of batch splits.

    Returns:
      list: List of dictionaries containing batch splits.
    """
    # Build the Batch Query using Windows and run query
    self._debug("_get_batch_splits(): Running Batch Split Query")
    key_rows = self.source.group_by(self.alias_batch_split_key).aggregate(key_count=self.source[self.alias_batch_split_key].count())
    window_spec = ibis.window(order_by=key_rows[self.alias_batch_split_key].asc(), preceding=None, following=0)
    batch_stamped = key_rows.mutate(batch=(key_rows.key_count.sum().over(window_spec) / self.approx_split_size).cast('int'))
    batch_limits = batch_stamped.group_by('batch').aggregate(batch_rows=batch_stamped.key_count.sum(), lower_limit=batch_stamped[self.alias_batch_split_key].min(), upper_limit=batch_stamped[self.alias_batch_split_key].max())

    # Store the Batch Split Query
    self.batch_split_query = str(batch_limits.compile())

    # Get the Batch Dictionary
    self.batch_splits = batch_limits.to_pandas().to_dict('records')

    # Set the Number of Batches
    if self.approx_batch_count != len(self.batch_splits):
      self.approx_batch_count = len(self.batch_splits)
      self._debug(f"_get_batch_splits(): Batch Count changed to {self.approx_batch_count}")

    # Return the Batch Splits
    return self.batch_splits
  #=============================================================================================================
  def set_batch_split_key(self, src_batch_split_key: str=None):
    """
    Set the batch split key with the column having the highest cardinality.

    Parameters:
        src_batch_split_key (str): Batch split key, indicating which column should be chosen for batching.

    Returns:
        tuple: A tuple containing the source batch split key and the corresponding target batch split key.
    """
    # Setting Batch Split Key if Passed and Different from Default
    set_flag = None
    if src_batch_split_key and src_batch_split_key != self.src_batch_split_key:
      self._debug("set_batch_split_key(): Forced: Setting Source & Alias Batch Split Key")
      self.src_batch_split_key = src_batch_split_key
      self.alias_batch_split_key = [ k for k,v in self.src_alias_cols.items() if v == self.src_batch_split_key ][0]
      set_flag = True

    # No Default Source Batch Split Key Set, Hence determining
    elif not self.src_batch_split_key:
      # If more than 1 Key Column, Search src_batch_split_key
      if len(self.alias_keys) > 1:
        self._debug("set_batch_split_key(): Mulitple Keys: Searching Source & Alias Batch Split Key")
        key_nuniques = { f'__nunique_{key_col}': self.source[key_col].nunique() for key_col in self.alias_keys }
        key_split_dict = self.source.aggregate(**key_nuniques).to_pandas().to_dict('records')[0]
        key_split_dict = { k: v for k, v in key_split_dict.items() if k.startswith('__nunique_')}
        # Set the Source Batch Key Column Name
        self.alias_batch_split_key = max(key_split_dict, key=key_split_dict.get).removeprefix('__nunique_')
        self.src_batch_split_key = self.src_alias_cols[self.alias_batch_split_key]

      # If only 1 Key Column, return src_batch_split_key
      else:
        self._debug("set_batch_split_key(): Single Key: Setting Source & Alias Batch Split Key")
        self.src_batch_split_key = self.src_key_cols[0]
        self.alias_batch_split_key = [ k for k,v in self.src_alias_cols.items() if v == self.src_batch_split_key ][0]

      # Set Flag
      set_flag = True

    # Default Source Batch Split Key Set and no need to split again
    else:
      self._debug("set_batch_split_key(): Default: Setting Alias Batch Split Key")
      self.alias_batch_split_key = [ k for k,v in self.src_alias_cols.items() if v == self.src_batch_split_key ][0]
      set_flag = True

    # Batch Split Key Not Set
    if not set_flag:
      self._debug("set_batch_split_key(): Batch Split Key Not Set")
      return None, None

    # Setting Target Batch Split Key
    self._debug("set_batch_split_key(): Setting Target Batch Split Key")
    self.tgt_batch_split_key = self.tgt_alias_cols[self.alias_batch_split_key]

    # Return Source & Target Batch Split Key
    self._debug(f"set_batch_split_key(): Batch Split Key = ({self.src_batch_split_key},{self.tgt_batch_split_key})")
    return (self.src_batch_split_key,self.tgt_batch_split_key)
  #=============================================================================================================
  def get_validation_dict(self, show_results: bool=False):
    """
    Get the validation dict based on set parameters.

    Parameters:
      show_results (bool): Whether to print the validation dictionary or not

    Returns:
      dict: Validation dictionary containing validation details.
    """
    # Populate Validation Dict
    validation_dict = { 'src_row_count': self.src_row_count, 'tgt_row_count': self.tgt_row_count, 'validation_method': self.validation_method }
    if self.validation_method == 'detailed':
       validation_dict['detailed_row_limit'] = self.detailed_row_limit
    elif self.validation_method == 'summary':
       validation_dict['summary_batches'] = self.summary_batches
    if self.approx_batch_count > 0:
       validation_dict['src_batch_split_key'] = self.src_batch_split_key

    # Print Validation Dictionary
    if show_results:
      for col, val in validation_dict.items():
        log(f"   # {col}={val}")
      if self.approx_batch_count > 0:
        log(f"   # approx_batch_count={self.approx_batch_count}")
        log(f"   # approx_split_size={self.approx_split_size}")

    # Return Validation Dictionary
    return validation_dict
  #=============================================================================================================
  def set_validation_method(self, detailed_row_limit: int=None, batches_threshold: int=None, summary_batches: int=None, validation_method: str=None, src_batch_split_key: str=None, get_splits: bool=False):
    """
    Set the validation method based on specified parameters.

    Parameters:
      detailed_row_limit (int): Number of rows to validate in one shot for batching.
      batches_threshold (int): Threshold number of detailed batches possible, beyond which it will be a summary validation.
      summary_batches (int): Number of batches to try to split into for summary validation.
      validation_method (str): Method of validation, whether detailed or summary.
      src_batch_split_key (str): Batch split key, indicating which column should be chosen for batching.
      get_splits (bool): Flag indicating whether to obtain batch splits.

    Returns:
      dict: Validation dictionary containing validation details.
    """
    # Restore From Self
    detailed_row_limit = detailed_row_limit if detailed_row_limit else self.detailed_row_limit
    batches_threshold = batches_threshold if batches_threshold else self.batches_threshold
    summary_batches = summary_batches if summary_batches else self.summary_batches
    validation_method = validation_method if validation_method else self.validation_method
    src_batch_split_key = src_batch_split_key if src_batch_split_key else self.src_batch_split_key

    # Fill Default Values
    self.detailed_row_limit = detailed_row_limit if detailed_row_limit else 100000
    self.batches_threshold = batches_threshold if batches_threshold else 5
    self.summary_batches = summary_batches if summary_batches else 10
    validation_method = validation_method if validation_method else 'auto'

    # Parameter Validation
    if validation_method not in ('detailed', 'summary', 'auto'):
      raise Exception("Invalid value for str:validation_method, must be in ['detailed','summary','auto']")
    if src_batch_split_key and src_batch_split_key not in self.src_matched_cols:
      raise Exception(f'src_batch_split_key: {src_batch_split_key} not present in Source Table')

    # Get Source & Target Count
    self.src_row_count = int(self.source.count().to_pandas())
    self.tgt_row_count = int(self.target.count().to_pandas())

    # No Rows in Source
    if self.src_row_count == 0:
      self.validation_method = 'skip'
      self.approx_batch_count = 0

    # Detailed - No Batch
    elif validation_method != 'summary' and self.src_row_count < self.detailed_row_limit:
      self.validation_method = 'detailed'
      self.approx_batch_count = 0

    # Detailed - Batched by detailed_row_limit
    elif validation_method != 'summary' and ( self.src_row_count < self.detailed_row_limit * self.batches_threshold or validation_method == 'detailed' ):
      self.validation_method = 'detailed'
      self.approx_batch_count = math.ceil(self.src_row_count/self.detailed_row_limit)

    # Summary - Batches by summary_batches
    else:
      self.validation_method = 'summary'
      self.approx_batch_count = self.summary_batches if self.summary_batches>1 else 0

    # Get Batch Split Key, if Splits
    if self.approx_batch_count == 0:
      self.src_batch_split_key = None
      self.tgt_batch_split_key = None
      self.approx_split_size = None

    # Set the Batch Split Key and Batch Splits
    else:
      self._debug("set_validation_method(): Calling set_batch_split_key()")
      approx_split_size = int(round(self.src_row_count/self.approx_batch_count,-2))

      # Get Batch Splits if no changes, else avoid rerunning _get_batch_splits
      if self.set_batch_split_key(src_batch_split_key) or self.approx_split_size != approx_split_size:
        # Find & Set the Batch Split Dict
        self.approx_split_size = approx_split_size
        if get_splits:
          self._debug("set_validation_method(): Calling _get_batch_splits()")
          self._get_batch_splits()

    # Print & Return the Validation Dict
    self._debug("set_validation_method(): Calling get_validation_dict()")
    return self.get_validation_dict(show_results=True)
  #=============================================================================================================
  def detailed_data_validation(self, detailed_row_limit: int=None, src_batch_split_key: str=None, auto :bool=False):
    """
    Perform Detailed data validation.

    Parameters:
      detailed_row_limit (int): Number of rows to validate in one shot for detailed validation.
      src_batch_split_key (str): Batch split key, indicating which column should be chosen for batching.
      auto (bool): Flag indicating whether called directly from auto_data_validation. Default is False.

    Returns:
      pandas.DataFrame: Detailed validation summary DataFrame.
    """
    # Empty Dataframes
    df_data_summary = pd.DataFrame()

    # If not called directly from auto_data_validation , Reset all Variables
    if not auto:
      self._debug("detailed_data_validation(): Resetting Validation Variables")
      self.validation_method = None
      self.src_batch_split_key = None

      # Set the Validation Method
      self._debug("detailed_data_validation(): Calling set_validation_method()")
      self.set_validation_method( detailed_row_limit=detailed_row_limit,
                                  batches_threshold=None,
                                  summary_batches=None,
                                  validation_method='detailed',
                                  src_batch_split_key=src_batch_split_key,
                                  get_splits = True )

    # Select Alias Cols from Source to keep Order
    alias_cols = self.src_alias_cols.keys()

    # Detailed - No Batch
    if self.approx_batch_count == 0:
      log(f"[INFO] FULL TABLE - Running Detailed Validation for Entire Table")
      src_df = self.source.select(alias_cols).to_pandas()
      tgt_df = self.target.select(alias_cols).to_pandas()
      self._debug("detailed_data_validation(): Calling _df_detailed_comparison()")
      df_data_summary = self._df_detailed_comparison(src_df, tgt_df)

    # Detailed - Batches
    else:
      for split in self.batch_splits:
        log(f"""[INFO] BATCH {split['batch']} ({split['batch_rows']} rows) - Running Detailed Validation for ("{self.src_batch_split_key}","{self.tgt_batch_split_key}") BETWEEN {split['lower_limit']} AND {split['upper_limit']}""")
        src_df = self.source.filter(self.source[self.alias_batch_split_key].between(split['lower_limit'], split['upper_limit'])).select(alias_cols).to_pandas()
        tgt_df = self.target.filter(self.target[self.alias_batch_split_key].between(split['lower_limit'], split['upper_limit'])).select(alias_cols).to_pandas()
        self._debug("detailed_data_validation(): Calling _df_detailed_comparison() for BATCH")
        batch_df = self._df_detailed_comparison(src_df, tgt_df, split)
        df_data_summary = concat_dfs(df_data_summary, batch_df)

    # Return Summary Dataframe
    return df_data_summary
  #=============================================================================================================
  def summary_data_validation(self, summary_batches: int=None, src_batch_split_key: str=None, auto :bool=False):
    """
    Perform Summary data validation.

    Parameters:
      summary_batches (int): Number of batches to try to split into for summary validation.
      src_batch_split_key (str): Batch split key, what column should be chosen for batching.
      auto (bool): Flag indicating whether called directly from auto_data_validation. Default is False.

    Returns:
      pandas.DataFrame: Summary DataFrame containing the comparison results.
    """
    # Empty Dataframes
    df_data_summary = pd.DataFrame()

    # If not called directly from auto_data_validation , Reset all Variables
    if not auto:
      # Reset Variables
      self._debug("summary_data_validation(): Resetting Validation Variables")
      self.validation_method = None
      self.src_batch_split_key = None

      # Set the Validation Method
      self._debug("summary_data_validation(): Calling set_validation_method()")
      self.set_validation_method( detailed_row_limit=None,
                                  batches_threshold=None,
                                  summary_batches=summary_batches,
                                  validation_method='summary',
                                  src_batch_split_key=src_batch_split_key,
                                  get_splits = True )

    # Select Alias Cols from Source to keep Order
    alias_cols = self.src_alias_cols.keys()

    # Build Source & Target Select Expression
    src_agg_expr = OrderedDict()
    tgt_agg_expr = OrderedDict()
    for alias_col in alias_cols:
      src_agg_expr[f'_unq_{alias_col}'] = self.source[alias_col].nunique()
      tgt_agg_expr[f'_unq_{alias_col}'] = self.target[alias_col].nunique()
      src_agg_expr[f'_min_{alias_col}'] = self.source[alias_col].min()
      tgt_agg_expr[f'_min_{alias_col}'] = self.target[alias_col].min()
      src_agg_expr[f'_max_{alias_col}'] = self.source[alias_col].max()
      tgt_agg_expr[f'_max_{alias_col}'] = self.target[alias_col].max()

    # Summary - No Batch
    if self.approx_batch_count == 0:
      log(f"[INFO] FULL TABLE - Running Summary Validation for Entire Table")
      # Get the Aggregate COUNT DISTINCT, MAX & MIN for all Columns
      src_df = self.source.aggregate(**src_agg_expr).to_pandas()
      tgt_df = self.target.aggregate(**tgt_agg_expr).to_pandas()
      self._debug("summary_data_validation(): Calling _df_summary_comparison()")
      df_data_summary = self._df_summary_comparison(src_df, tgt_df)

    # Summary - Batches
    else:
      for split in self.batch_splits:
        log(f"""[INFO] BATCH {split['batch']} ({split['batch_rows']} rows) - Running Summary Validation for ("{self.src_batch_split_key}","{self.tgt_batch_split_key}") BETWEEN {split['lower_limit']} AND {split['upper_limit']}""")
        src_df = self.source.filter(self.source[self.alias_batch_split_key].between(split['lower_limit'], split['upper_limit'])).aggregate(**src_agg_expr).to_pandas()
        tgt_df = self.target.filter(self.target[self.alias_batch_split_key].between(split['lower_limit'], split['upper_limit'])).aggregate(**tgt_agg_expr).to_pandas()
        self._debug("summary_data_validation(): Calling _df_summary_comparison() for BATCH")
        batch_df = self._df_summary_comparison(src_df, tgt_df, split)
        df_data_summary = concat_dfs(df_data_summary, batch_df)

    # Return Summary Dataframe
    return df_data_summary
  #=============================================================================================================
  def auto_data_validation(self, detailed_row_limit: int=None, batches_threshold: int=None, summary_batches: int=None, validation_method: str=None, src_batch_split_key: str=None):
    """
    Perform Automatic data validation.

    Parameters:
      detailed_row_limit (int): Number of rows to validate in one shot for batching. Default is 100000.
      batches_threshold (int): Threshold number of detailed batches possible, beyond which it will be a summary validation. Default is 5.
      summary_batches (int): Number of batches to try to split into for summary validation. Default is 10.
      validation_method (str): Method of validation, whether detailed or summary. Default is automatically chosen by logic.
      src_batch_split_key (str): Batch split key, what column should be chosen for batching. Default is the column with high cardinality.

    Returns:
      pandas.DataFrame: Concatenated DataFrame containing the table validation summary and data summary.
    """
    # Set the Validation Method
    self._debug("auto_data_validation(): Calling set_validation_method()")
    self.set_validation_method( detailed_row_limit=detailed_row_limit,
                                batches_threshold=batches_threshold,
                                summary_batches=summary_batches,
                                validation_method=validation_method,
                                src_batch_split_key=src_batch_split_key,
                                get_splits = True )

    # Get the Table Validation Summary Dataframe
    self._debug("auto_data_validation(): Calling _get_table_counts_df()")
    df_table_summary = self._get_table_counts_df()

    # Detailed Validation
    if self.validation_method == 'detailed':
      self._debug("auto_data_validation(): Calling detailed_data_validation()")
      df_data_summary = self.detailed_data_validation(auto=True)

    # Summary Validation
    elif self.validation_method == 'summary':
      self._debug("auto_data_validation(): Calling summary_data_validation()")
      df_data_summary = self.summary_data_validation(auto=True)

    # Return Summary Dataframe
    return concat_dfs(df_table_summary, df_data_summary)
  #=============================================================================================================
