"""
Microsoft Fabric SQL Connector v5.2
Connects to SALIC_Finance_Warehouse for CFG Ukraine financial data

Schema discovered:
- Main View: vw_Fact_Actuals_SALIC_Ukraine
- Dimension Tables: Dim_Account, Dim_Entity, Dim_Year, Dim_Period, Dim_Scenario
- Account codes use FinalParentAccountCode (e.g., 'FCCS_Gross Profit', 'Cash and cash_equivalents')
- Available years: 2024, 2025, 2026
- Scenarios: Actual, Apr_Forecast, OEP_Plan
"""
import os
from typing import Dict, List, Any, Optional
from decimal import Decimal
from dotenv import load_dotenv

# Load environment variables
load_dotenv(".env", override=True)

# Try to import pyodbc
try:
    import pyodbc
    PYODBC_AVAILABLE = True
except ImportError:
    PYODBC_AVAILABLE = False
    print("⚠️ pyodbc not installed. Install with: pip install pyodbc")

# Configuration from environment
FABRIC_SQL_ENDPOINT = os.getenv("FABRIC_SQL_ENDPOINT", "c62kdprxik4ebmbak76otk63im-qzbcr6tjdtcexclylqd6vaz3fe.datawarehouse.fabric.microsoft.com")
FABRIC_DATABASE = os.getenv("FABRIC_DATABASE", "salic_finance_warehouse")
AZURE_TENANT_ID = os.getenv("AZURE_TENANT_ID", "")
AZURE_CLIENT_ID = os.getenv("AZURE_CLIENT_ID", "")
AZURE_CLIENT_SECRET = os.getenv("AZURE_CLIENT_SECRET", "")
USE_MOCK_DATA = os.getenv("USE_MOCK_DATA", "true").lower() == "true"

# Schema Constants (discovered from your database)
MAIN_VIEW = "vw_Fact_Actuals_SALIC_Ukraine"
FACT_TABLE = "Fact_Actuals"
FORECAST_TABLE = "Fact_ForecastBudget"


class FabricConnector:
    """
    Connector for Microsoft Fabric SQL Endpoint using Service Principal.
    Connects to SALIC_Finance_Warehouse for CFG Ukraine financial data.
    """
    
    def __init__(self):
        self.connection = None
        self.connected = False
        
        # Validate configuration
        if not AZURE_TENANT_ID or not AZURE_CLIENT_ID or not AZURE_CLIENT_SECRET:
            print("⚠️ Service Principal credentials not configured in .env")
            self.credentials_valid = False
        else:
            self.credentials_valid = True
            print(f"✅ Fabric configuration loaded")
            print(f"   Endpoint: {FABRIC_SQL_ENDPOINT[:50]}...")
            print(f"   Database: {FABRIC_DATABASE}")
    
    def _get_connection_string(self) -> str:
        """Get connection string for Service Principal authentication."""
        return (
            f"Driver={{ODBC Driver 18 for SQL Server}};"
            f"Server={FABRIC_SQL_ENDPOINT};"
            f"Database={FABRIC_DATABASE};"
            f"Encrypt=Yes;"
            f"TrustServerCertificate=No;"
            f"Authentication=ActiveDirectoryServicePrincipal;"
            f"UID={AZURE_CLIENT_ID}@{AZURE_TENANT_ID};"
            f"PWD={AZURE_CLIENT_SECRET};"
        )
    
    def connect(self) -> bool:
        """Establish connection to Fabric SQL endpoint."""
        if not PYODBC_AVAILABLE:
            print("❌ Cannot connect: pyodbc not installed")
            return False
        
        if not self.credentials_valid:
            print("❌ Cannot connect: Service Principal credentials not configured")
            return False
        
        try:
            conn_str = self._get_connection_string()
            self.connection = pyodbc.connect(conn_str)
            self.connected = True
            print("✅ Connected to Microsoft Fabric (SALIC_Finance_Warehouse)")
            return True
        except Exception as e:
            print(f"❌ Fabric connection failed: {e}")
            self.connected = False
            return False
    
    def execute_query(self, sql: str) -> Dict[str, Any]:
        """Execute a SQL query and return results."""
        result = {
            "success": False,
            "columns": [],
            "rows": [],
            "row_count": 0,
            "error": None
        }
        
        if not self.connected:
            if not self.connect():
                result["error"] = "Failed to connect to Fabric"
                return result
        
        try:
            cursor = self.connection.cursor()
            cursor.execute(sql)
            
            columns = [column[0] for column in cursor.description]
            result["columns"] = columns
            
            rows = cursor.fetchall()
            result["rows"] = []
            for row in rows:
                row_dict = {}
                for i, col in enumerate(columns):
                    value = row[i]
                    if isinstance(value, Decimal):
                        value = float(value)
                    row_dict[col] = value
                result["rows"].append(row_dict)
            
            result["row_count"] = len(result["rows"])
            result["success"] = True
            cursor.close()
            
        except Exception as e:
            result["error"] = str(e)
            print(f"❌ Query execution failed: {e}")
        
        return result
    
    def get_financial_summary(self, year: int = 2024) -> Dict:
        """
        Get financial summary for CFG Ukraine.
        Uses the correct FinalParentAccountCode values from your schema.
        """
        sql = f"""
        SELECT 
            a.FinalParentAccountCode,
            s.ScenarioName,
            SUM(CAST(f.Amount AS DECIMAL(18,2))) AS TotalAmount
        FROM {MAIN_VIEW} f
        JOIN Dim_Account a ON f.AccountKey = a.AccountKey
        JOIN Dim_Year y ON f.YearKey = y.YearKey
        JOIN Dim_Scenario s ON f.ScenarioKey = s.ScenarioKey
        WHERE y.CalendarYear = {year}
          AND s.ScenarioName = 'Actual'
          AND a.FinalParentAccountCode IN (
              'FCCS_Gross Profit',
              'FCCS_Cost of Sales', 
              'FCCS_Continuing Operations Income',
              'FCCS_Current Assets',
              'FCCS_Current Liabilities',
              'FCCS_Owners Equity',
              'Cash and cash_equivalents',
              'Biological assets',
              'Trade receivables',
              'Trade payables'
          )
        GROUP BY a.FinalParentAccountCode, s.ScenarioName
        ORDER BY a.FinalParentAccountCode
        """
        return self.execute_query(sql)
    
    def get_monthly_data(self, account_code: str, year: int = 2024, scenario: str = 'Actual') -> Dict:
        """Get monthly data for a specific account."""
        sql = f"""
        SELECT 
            p.PeriodName,
            p.PeriodNumber,
            SUM(CAST(f.Amount AS DECIMAL(18,2))) AS Amount
        FROM {MAIN_VIEW} f
        JOIN Dim_Account a ON f.AccountKey = a.AccountKey
        JOIN Dim_Year y ON f.YearKey = y.YearKey
        JOIN Dim_Period p ON f.PeriodKey = p.PeriodKey
        JOIN Dim_Scenario s ON f.ScenarioKey = s.ScenarioKey
        WHERE y.CalendarYear = {year}
          AND s.ScenarioName = '{scenario}'
          AND a.FinalParentAccountCode = '{account_code}'
        GROUP BY p.PeriodName, p.PeriodNumber
        ORDER BY p.PeriodNumber
        """
        return self.execute_query(sql)
    
    def get_all_accounts_summary(self, year: int = 2024) -> Dict:
        """Get summary of all accounts for a year."""
        sql = f"""
        SELECT TOP 50
            a.FinalParentAccountCode,
            p.PeriodName,
            s.ScenarioName,
            SUM(CAST(f.Amount AS DECIMAL(18,2))) AS TotalAmount
        FROM {MAIN_VIEW} f
        JOIN Dim_Account a ON f.AccountKey = a.AccountKey
        JOIN Dim_Year y ON f.YearKey = y.YearKey
        JOIN Dim_Period p ON f.PeriodKey = p.PeriodKey
        JOIN Dim_Scenario s ON f.ScenarioKey = s.ScenarioKey
        WHERE y.CalendarYear = {year}
          AND s.ScenarioName = 'Actual'
        GROUP BY a.FinalParentAccountCode, p.PeriodName, s.ScenarioName
        HAVING SUM(CAST(f.Amount AS DECIMAL(18,2))) <> 0
        ORDER BY a.FinalParentAccountCode, p.PeriodName
        """
        return self.execute_query(sql)
    
    def get_available_account_codes(self) -> Dict:
        """Get list of all available account codes."""
        sql = """
        SELECT DISTINCT FinalParentAccountCode
        FROM Dim_Account
        WHERE FinalParentAccountCode IS NOT NULL
        ORDER BY FinalParentAccountCode
        """
        return self.execute_query(sql)
    
    def get_income_statement(self, year: int = 2024, period: str = None) -> Dict:
        """Get income statement data."""
        period_filter = f"AND p.PeriodName = '{period}'" if period else ""
        sql = f"""
        SELECT 
            a.FinalParentAccountCode,
            p.PeriodName,
            SUM(CAST(f.Amount AS DECIMAL(18,2))) AS Amount
        FROM {MAIN_VIEW} f
        JOIN Dim_Account a ON f.AccountKey = a.AccountKey
        JOIN Dim_Year y ON f.YearKey = y.YearKey
        JOIN Dim_Period p ON f.PeriodKey = p.PeriodKey
        JOIN Dim_Scenario s ON f.ScenarioKey = s.ScenarioKey
        WHERE y.CalendarYear = {year}
          AND s.ScenarioName = 'Actual'
          AND a.FinalParentAccountCode LIKE 'FCCS_%'
          {period_filter}
        GROUP BY a.FinalParentAccountCode, p.PeriodName
        ORDER BY a.FinalParentAccountCode, p.PeriodName
        """
        return self.execute_query(sql)
    
    def get_balance_sheet(self, year: int = 2024, period: str = 'Dec') -> Dict:
        """Get balance sheet data for a specific period."""
        sql = f"""
        SELECT 
            a.FinalParentAccountCode,
            SUM(CAST(f.Amount AS DECIMAL(18,2))) AS Amount
        FROM {MAIN_VIEW} f
        JOIN Dim_Account a ON f.AccountKey = a.AccountKey
        JOIN Dim_Year y ON f.YearKey = y.YearKey
        JOIN Dim_Period p ON f.PeriodKey = p.PeriodKey
        JOIN Dim_Scenario s ON f.ScenarioKey = s.ScenarioKey
        WHERE y.CalendarYear = {year}
          AND s.ScenarioName = 'Actual'
          AND p.PeriodName = '{period}'
          AND (
              a.FinalParentAccountCode LIKE 'FCCS_Current%'
              OR a.FinalParentAccountCode LIKE 'FCCS_Long Term%'
              OR a.FinalParentAccountCode LIKE 'FCCS_Owner%'
              OR a.FinalParentAccountCode LIKE '%assets%'
              OR a.FinalParentAccountCode LIKE '%liabilities%'
              OR a.FinalParentAccountCode LIKE '%receivables%'
              OR a.FinalParentAccountCode LIKE '%payables%'
              OR a.FinalParentAccountCode = 'Cash and cash_equivalents'
          )
        GROUP BY a.FinalParentAccountCode
        HAVING SUM(CAST(f.Amount AS DECIMAL(18,2))) <> 0
        ORDER BY a.FinalParentAccountCode
        """
        return self.execute_query(sql)
    
    def close(self):
        """Close the database connection."""
        if self.connection:
            self.connection.close()
            self.connected = False
            print("✅ Fabric connection closed")


class MockFabricConnector:
    """Mock connector for testing without real Fabric connection."""
    
    def __init__(self):
        self.connected = True
        print("⚠️ Using MOCK Fabric connector (USE_MOCK_DATA=true)")
    
    def connect(self) -> bool:
        return True
    
    def execute_query(self, sql: str) -> Dict[str, Any]:
        """Return mock data based on query patterns."""
        return {
            "success": True,
            "columns": ["FinalParentAccountCode", "Amount"],
            "rows": [],
            "row_count": 0,
            "error": None
        }
    
    def get_financial_summary(self, year: int = 2024) -> Dict:
        return {"success": True, "columns": [], "rows": [], "row_count": 0, "error": None}
    
    def get_monthly_data(self, account_code: str, year: int = 2024, scenario: str = 'Actual') -> Dict:
        return {"success": True, "columns": [], "rows": [], "row_count": 0, "error": None}
    
    def get_all_accounts_summary(self, year: int = 2024) -> Dict:
        return {"success": True, "columns": [], "rows": [], "row_count": 0, "error": None}
    
    def get_available_account_codes(self) -> Dict:
        return {"success": True, "columns": [], "rows": [], "row_count": 0, "error": None}
    
    def get_income_statement(self, year: int = 2024, period: str = None) -> Dict:
        return {"success": True, "columns": [], "rows": [], "row_count": 0, "error": None}
    
    def get_balance_sheet(self, year: int = 2024, period: str = 'Dec') -> Dict:
        return {"success": True, "columns": [], "rows": [], "row_count": 0, "error": None}
    
    def close(self):
        pass


def get_connector(use_mock: bool = None):
    """Factory function to get the appropriate connector."""
    if use_mock is None:
        use_mock = USE_MOCK_DATA
    
    if use_mock:
        return MockFabricConnector()
    
    if not PYODBC_AVAILABLE:
        print("⚠️ pyodbc not available, falling back to mock connector")
        return MockFabricConnector()
    
    return FabricConnector()


# =============================================================================
# TEST
# =============================================================================

if __name__ == "__main__":
    print("=" * 70)
    print("Testing Fabric Connector v5.2")
    print("=" * 70)
    print(f"USE_MOCK_DATA: {USE_MOCK_DATA}")
    print("-" * 70)
    
    connector = get_connector()
    
    if connector.connect():
        # Test 1: Financial Summary for 2024
        print("\n📊 Test 1: Financial Summary (2024)")
        result = connector.get_financial_summary(2024)
        if result["success"]:
            print(f"✅ Retrieved {result['row_count']} rows")
            for row in result["rows"][:10]:
                print(f"   {row}")
        else:
            print(f"❌ Error: {result['error']}")
        
        # Test 2: Monthly Cash Data
        print("\n📊 Test 2: Monthly Cash Data (2024)")
        result = connector.get_monthly_data('Cash and cash_equivalents', 2024)
        if result["success"]:
            print(f"✅ Retrieved {result['row_count']} rows")
            for row in result["rows"]:
                print(f"   {row}")
        else:
            print(f"❌ Error: {result['error']}")
        
        # Test 3: Balance Sheet
        print("\n📊 Test 3: Balance Sheet (Dec 2024)")
        result = connector.get_balance_sheet(2024, 'Dec')
        if result["success"]:
            print(f"✅ Retrieved {result['row_count']} rows")
            for row in result["rows"][:15]:
                print(f"   {row}")
        else:
            print(f"❌ Error: {result['error']}")
        
        # Test 4: Available Account Codes
        print("\n📊 Test 4: Available Account Codes")
        result = connector.get_available_account_codes()
        if result["success"]:
            print(f"✅ Retrieved {result['row_count']} account codes")
            for row in result["rows"][:20]:
                print(f"   - {row['FinalParentAccountCode']}")
        else:
            print(f"❌ Error: {result['error']}")
        
        connector.close()
    else:
        print("❌ Could not establish connection")