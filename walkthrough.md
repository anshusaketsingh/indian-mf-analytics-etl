# Changes Applied

The `Date` and `date` columns have been successfully renamed to `NAV_Date` and `Sensex_Holiday_Date` across the codebase.
- Killed the running `main.py` task.
- Cleared the local parquet cache in the `data/` folder.
- Updated caching logic, data fetchers, the pipeline orchestrator, and all the exporters to use the new names.
- **Update**: Renamed `Scheme_Name` to `Mutual_Fund_Name` across the metadata fetcher and all exporters.
- **Update**: Renamed all generic columns in the NAV and Holiday tables to their prefix-specific versions.

# Column Naming Analysis

Here is the final list of columns for the three main tables.

## Table: `MutualFund_NAV`

| Column Name | Status |
| :--- | :--- |
| `Scheme_Code` | *(No change)* |
| `NAV_Date` | **Updated** (was `Date`) |
| `NAV` | *(No change)* |
| `NAV_Year` | **Updated** (was `Year`) |
| `NAV_Month` | **Updated** (was `Month`) |
| `NAV_Day` | **Updated** (was `Day`) |
| `NAV_Weekday` | **Updated** (was `Weekday`) |

## Table: `Indian_Sensex_Holiday`

| Column Name | Status |
| :--- | :--- |
| `Sensex_Holiday_Date` | **Updated** (was `date`) |
| `Holiday_Name` | **Updated** (was `holiday`) |
| `Holiday_DayOfWeek` | **Updated** (was `day`) |
| `Holiday_Source` | **Updated** (was `source`) |
| `Holiday_Year` | **Updated** (was `year`) |

## Table: `MutualFund_Metadata`

Most columns in the metadata table were already very well-named and specific.

| Column Name | Status |
| :--- | :--- |
| `Scheme_Code` | *(No change)* |
| `Mutual_Fund_Name`| **Updated** (was `Scheme_Name`) |
| `Raw_Scheme_Name` | *(No change)* |
| `Fund_House` | *(No change)* |
| `Scheme_Type` | *(No change)* |
| `Scheme_Category` | *(No change)* |
| `Fund_Category` | *(No change)* |
| `Plan_Type` | *(No change)* |
| `Investment_Plan` | *(No change)* |
| `Scheme_Start_Date` | *(No change)* |
| `Scheme_Start_Date_Info`| *(No change)* |
| `Current_NAV` | *(No change)* |
| `Current_NAV_Date` | *(No change)* |
| `Last_Updated` | *(No change)* |
| `Asset_Class` | *(No change)* |
| `1_Month_Ago_Date` | *(No change)* (and same for all 3M, 6M, 1Y, 3Y, etc. columns). |
| `1_Month_Ago_NAV` | *(No change)* |
