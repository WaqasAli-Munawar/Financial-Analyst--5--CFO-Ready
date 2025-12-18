"""
Fabric Data Explorer - Diagnose SALIC_Finance_Warehouse Schema
This script helps discover the actual data structure and values
"""
import os
from dotenv import load_dotenv

load_dotenv(".env", override=True)

import pyodbc
from decimal import Decimal

# Connection settings
FABRIC_SQL_ENDPOINT = os.getenv("FABRIC_SQL_ENDPOINT")
FABRIC_DATABASE = os.getenv("FABRIC_DATABASE")
AZURE_TENANT_ID = os.getenv("AZURE_TENANT_ID")
AZURE_CLIENT_ID = os.getenv("AZURE_CLIENT_ID")
AZURE_CLIENT_SECRET = os.getenv("AZURE_CLIENT_SECRET")

def get_connection():
    conn_str = (
        f"Driver={{ODBC Driver 18 for SQL Server}};"
        f"Server={FABRIC_SQL_ENDPOINT};"
        f"Database={FABRIC_DATABASE};"
        f"Encrypt=Yes;"
        f"TrustServerCertificate=No;"
        f"Authentication=ActiveDirectoryServicePrincipal;"
        f"UID={AZURE_CLIENT_ID}@{AZURE_TENANT_ID};"
        f"PWD={AZURE_CLIENT_SECRET};"
    )
    return pyodbc.connect(conn_str)

def run_query(conn, sql, description):
    print(f"\n{'='*60}")
    print(f"📊 {description}")
    print(f"{'='*60}")
    print(f"SQL: {sql[:200]}..." if len(sql) > 200 else f"SQL: {sql}")
    print("-" * 60)
    
    try:
        cursor = conn.cursor()
        cursor.execute(sql)
        columns = [col[0] for col in cursor.description]
        rows = cursor.fetchall()
        
        print(f"Columns: {columns}")
        print(f"Row count: {len(rows)}")
        print("\nData:")
        for i, row in enumerate(rows[:20]):  # Show first 20 rows
            row_dict = {}
            for j, col in enumerate(columns):
                val = row[j]
                if isinstance(val, Decimal):
                    val = float(val)
                row_dict[col] = val
            print(f"  {i+1}. {row_dict}")
        
        if len(rows) > 20:
            print(f"  ... and {len(rows) - 20} more rows")
        
        cursor.close()
        return rows
    except Exception as e:
        print(f"❌ Error: {e}")
        return []

def main():
    print("=" * 60)
    print("SALIC_Finance_Warehouse Data Explorer")
    print("=" * 60)
    
    conn = get_connection()
    print("✅ Connected to Fabric")
    
    # 1. List all tables/views
    run_query(conn, """
        SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE 
        FROM INFORMATION_SCHEMA.TABLES 
        ORDER BY TABLE_TYPE, TABLE_NAME
    """, "All Tables and Views in Database")
    
    # 2. Check columns in the main view
    run_query(conn, """
        SELECT COLUMN_NAME, DATA_TYPE 
        FROM INFORMATION_SCHEMA.COLUMNS 
        WHERE TABLE_NAME = 'vw_Fact_Actuals_SALIC_Ukraine'
        ORDER BY ORDINAL_POSITION
    """, "Columns in vw_Fact_Actuals_SALIC_Ukraine")
    
    # 3. Sample data from main view
    run_query(conn, """
        SELECT TOP 10 * 
        FROM vw_Fact_Actuals_SALIC_Ukraine
    """, "Sample Data from vw_Fact_Actuals_SALIC_Ukraine")
    
    # 4. Check Dim_Account values
    run_query(conn, """
        SELECT DISTINCT FinalParentAccountCode 
        FROM Dim_Account 
        WHERE FinalParentAccountCode IS NOT NULL
        ORDER BY FinalParentAccountCode
    """, "Distinct Account Codes in Dim_Account")
    
    # 5. Check Dim_Year values
    run_query(conn, """
        SELECT DISTINCT CalendarYear 
        FROM Dim_Year 
        ORDER BY CalendarYear
    """, "Available Years in Dim_Year")
    
    # 6. Check Dim_Scenario values
    run_query(conn, """
        SELECT DISTINCT ScenarioName 
        FROM Dim_Scenario 
        ORDER BY ScenarioName
    """, "Available Scenarios in Dim_Scenario")
    
    # 7. Try a simple aggregation
    run_query(conn, """
        SELECT TOP 20
            a.FinalParentAccountCode,
            y.CalendarYear,
            s.ScenarioName,
            COUNT(*) as RowCount,
            SUM(CAST(f.Amount AS DECIMAL(18,2))) AS TotalAmount
        FROM vw_Fact_Actuals_SALIC_Ukraine f
        LEFT JOIN Dim_Account a ON f.AccountKey = a.AccountKey
        LEFT JOIN Dim_Year y ON f.YearKey = y.YearKey
        LEFT JOIN Dim_Scenario s ON f.ScenarioKey = s.ScenarioKey
        GROUP BY a.FinalParentAccountCode, y.CalendarYear, s.ScenarioName
        ORDER BY TotalAmount DESC
    """, "Top 20 Account Aggregations (All Years)")
    
    # 8. Check what 2025 data looks like
    run_query(conn, """
        SELECT TOP 20
            a.FinalParentAccountCode,
            p.PeriodName,
            s.ScenarioName,
            SUM(CAST(f.Amount AS DECIMAL(18,2))) AS TotalAmount
        FROM vw_Fact_Actuals_SALIC_Ukraine f
        LEFT JOIN Dim_Account a ON f.AccountKey = a.AccountKey
        LEFT JOIN Dim_Year y ON f.YearKey = y.YearKey
        LEFT JOIN Dim_Period p ON f.PeriodKey = p.PeriodKey
        LEFT JOIN Dim_Scenario s ON f.ScenarioKey = s.ScenarioKey
        WHERE y.CalendarYear = 2025
        GROUP BY a.FinalParentAccountCode, p.PeriodName, s.ScenarioName
        HAVING SUM(CAST(f.Amount AS DECIMAL(18,2))) <> 0
        ORDER BY a.FinalParentAccountCode, p.PeriodName
    """, "2025 Data by Account and Period")
    
    # 9. Check 2024 data if 2025 is empty
    run_query(conn, """
        SELECT TOP 20
            a.FinalParentAccountCode,
            p.PeriodName,
            s.ScenarioName,
            SUM(CAST(f.Amount AS DECIMAL(18,2))) AS TotalAmount
        FROM vw_Fact_Actuals_SALIC_Ukraine f
        LEFT JOIN Dim_Account a ON f.AccountKey = a.AccountKey
        LEFT JOIN Dim_Year y ON f.YearKey = y.YearKey
        LEFT JOIN Dim_Period p ON f.PeriodKey = p.PeriodKey
        LEFT JOIN Dim_Scenario s ON f.ScenarioKey = s.ScenarioKey
        WHERE y.CalendarYear = 2024
        GROUP BY a.FinalParentAccountCode, p.PeriodName, s.ScenarioName
        HAVING SUM(CAST(f.Amount AS DECIMAL(18,2))) <> 0
        ORDER BY a.FinalParentAccountCode, p.PeriodName
    """, "2024 Data by Account and Period")
    
    conn.close()
    print("\n" + "=" * 60)
    print("✅ Diagnostic complete!")
    print("=" * 60)

if __name__ == "__main__":
    main()
