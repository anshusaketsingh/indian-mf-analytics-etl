# Indian Mutual Fund Analytics ETL - Data Dictionary

This document provides a comprehensive walkthrough of the exported data model. By default, the data is exported into star-schema `.parquet` files (with Tableau `.hyper`, SQLite, and CSV also supported depending on your pipeline settings), which serves as the single source of truth for Tableau, Power BI, and Python dashboards.

The output contains three primary tables (exported as separate `.parquet` files in `output/`):
1. **`MutualFund_NAV`** (`Indian_MF_Analytics_NAV.parquet`): Contains the daily Net Asset Value (NAV) historical data for all funds.
2. **`MutualFund_Metadata`** (`MutualFund_Metadata.parquet`): Contains descriptive attributes, categorizations, returns, CAGR, SIP, and XIRR for every mutual fund.
3. **`Indian_Sensex_Holiday`** (`Indian_Sensex_Holiday.parquet`): Contains the historical calendar of stock market holidays in India to aid in time-series padding and analysis.

---

## 1. Table: `MutualFund_Metadata`

This table is the dimension table containing one row per Mutual Fund (`Scheme_Code`). It provides all the necessary categorizations, names, and high-level performance snapshots.

| Column Name | Data Type | Description & Typical Values |
| :--- | :--- | :--- |
| `Scheme_Code` | Integer | The unique identifier assigned by AMFI (Association of Mutual Funds in India) for the fund. *Primary Key.* |
| `Mutual_Fund_Name` | String | A clean, human-readable name of the mutual fund (stripped of excessive modifiers). |
| `Raw_Scheme_Name` | String | The original, unedited name of the fund exactly as provided by the AMFI API. |
| `Fund_House` | String | The Asset Management Company (AMC) managing the fund (e.g., *HDFC Mutual Fund, SBI Mutual Fund*). |
| `Scheme_Type` | String | The overarching structure of the fund (e.g., *Open Ended Schemes, Close Ended Schemes*). |
| `Scheme_Category` | String | Detailed SEBI-defined category of the fund (e.g., *Equity Scheme - Large Cap Fund, Debt Scheme - Liquid Fund*). |
| `Fund_Category` | String | A simplified sub-category parsed from the `Scheme_Category` (e.g., *Large Cap Fund, Liquid Fund*). |
| `Asset_Class` | String | The highest-level asset classification. Values: *Equity, Debt, Hybrid, Liquid/Money Market, Index/ETF, Solution Oriented, Others*. |
| `Investment_Plan` | String | Indicates how the fund is distributed. Values: *Direct, Regular, ETF, Others*. |
| `Plan_Type` | String | Indicates the dividend/growth structure. Values: *Growth, IDCW, Dividend, Bonus, Others*. |
| `Scheme_Start_Date` | Date | The date the mutual fund scheme was launched/started. |
| `Scheme_Start_Date_Info` | String | Additional context regarding the start date (if any). |
| `Current_NAV` | Float | The most recently fetched Net Asset Value (NAV) for the fund. |
| `Current_NAV_Date` | Date | The date corresponding to the `Current_NAV`. |
| `Last_Updated` | Date | The timestamp indicating when this metadata row was last updated in the pipeline. |
| `[X]_Ago_Date` | Date | Historical reference dates (e.g., `1_Month_Ago_Date`, `1_Year_Ago_Date`) used to calculate point-to-point returns. |
| `[X]_Ago_NAV` | Float | Historical NAV values corresponding to the above reference dates. |
| `[X]_Return_Pct` | Float | The calculated percentage return from the historical reference date to the `Current_NAV_Date` (e.g., `1_Year_Return_Pct`). |
| `[X]_CAGR_Pct` | Float | The annualized return (Compound Annual Growth Rate) for the lump sum investment period. Only available for periods >= 1 Year (e.g., `3_Year_CAGR_Pct`). |
| `[X]_SIP_Return_Pct`| Float | The absolute return percentage assuming a fixed ₹10,000 monthly SIP over the historical period (e.g., `3_Year_SIP_Return_Pct`). |
| `[X]_SIP_XIRR_Pct` | Float | The annualized SIP return (Extended Internal Rate of Return) assuming a fixed ₹10,000 monthly SIP. Only available for periods >= 1 Year. |

---

## 2. Table: `MutualFund_NAV`

This table is the primary fact table containing the daily historical NAV data for the mutual funds. It is a massive time-series table. 

> [!TIP]
> **Join Condition**: Join this table to `MutualFund_Metadata` on `Scheme_Code = Scheme_Code`.

| Column Name | Data Type | Description & Typical Values |
| :--- | :--- | :--- |
| `Scheme_Code` | Integer | The unique AMFI identifier for the fund. *Foreign Key to MutualFund_Metadata.* |
| `NAV_Date` | Date | The date for which the NAV is reported. |
| `NAV` | Float | The Net Asset Value of the fund on that specific date. |
| `NAV_Year` | Integer | The year component extracted from `NAV_Date` (e.g., *2023, 2024*). Useful for quick year-over-year aggregations. |
| `NAV_Month` | Integer | The month component extracted from `NAV_Date` (e.g., *1, 12*). |
| `NAV_Day` | Integer | The day of the month extracted from `NAV_Date` (e.g., *1, 31*). |
| `NAV_Weekday` | String | The name of the day of the week (e.g., *Monday, Friday*). Mutual funds typically do not report NAVs on weekends. |

---

## 3. Table: `Indian_Sensex_Holiday`

This is a utility/dimension table that lists all official trading holidays for the Indian Stock Market (Sensex/BSE/NSE). It is highly useful for calculating true "trading days" and filling gaps in time-series data.

> [!TIP]
> **Join Condition**: Join this table to `MutualFund_NAV` on `Sensex_Holiday_Date = NAV_Date` (usually via a Left Join) to flag which dates were market holidays.

| Column Name | Data Type | Description & Typical Values |
| :--- | :--- | :--- |
| `Sensex_Holiday_Date` | Date | The date of the stock market holiday. |
| `Holiday_Name` | String | The name/occasion of the holiday (e.g., *Republic Day, Diwali, Mahashivratri*). |
| `Holiday_DayOfWeek` | String | The day of the week the holiday fell on (e.g., *Wednesday*). |
| `Holiday_Source` | String | The source from which the holiday record was fetched (e.g., *BSE*). |
| `Holiday_Year` | Integer | The year of the holiday. |

---

## Common Workflows & Best Practices

1. **Filtering by Fund Type**: 
   - Always apply filters on the `MutualFund_Metadata` table. 
   - Use `Asset_Class` for broad asset allocation (Equity vs Debt).
   - Use `Investment_Plan` to filter out "Regular" plans if you only want to analyze "Direct" plans.
   - Use `Plan_Type` to isolate "Growth" options from dividend-paying ("IDCW") options.

2. **Handling Missing Dates**: 
   - Mutual funds only report NAV on business days. Weekends and dates found in the `Indian_Sensex_Holiday` table will generally not have NAV entries. Ensure your time-series charts in BI tools are set to handle discrete/continuous dates appropriately so lines don't drop to zero.

3. **Performance Optimization**: 
   - `MutualFund_NAV` is a very large table. Whenever possible, filter your dashboard by `Asset_Class`, `Fund_House`, or a specific `Scheme_Code` before rendering massive line charts.
