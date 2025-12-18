# CFG Ukraine Smart Financial Agent v5.0

An intelligent RAG-based financial analytics agent for CFO and FP&A teams.

## Overview

This agent uses a **3-step RAG (Retrieval-Augmented Generation)** approach to answer any financial question about CFG Ukraine:

1. **Query Understanding** - LLM analyzes intent, extracts metrics and data type
2. **Context Retrieval** - Fetches relevant data from Knowledge Base and Fabric
3. **Response Generation** - LLM generates professional response with full context

## Architecture

```
User Query
    │
    ▼
┌─────────────────────┐
│ Query Understanding │  ← GPT-4o analyzes intent
│ (LLM-based)         │
└─────────────────────┘
    │
    ▼
┌─────────────────────┐
│ Context Retrieval   │  ← Knowledge Base + Fabric
│ (Intelligent)       │
└─────────────────────┘
    │
    ▼
┌─────────────────────┐
│ Response Generation │  ← GPT-4o with context
│ (LLM-based)         │
└─────────────────────┘
    │
    ▼
Professional Response
```

## Files

| File | Description |
|------|-------------|
| `smart_agent.py` | Main intelligent agent with RAG approach |
| `api.py` | FastAPI web service |
| `config.py` | Azure OpenAI and Fabric configuration |
| `fabric_connector.py` | Microsoft Fabric data connector |
| `conversation_memory.py` | Session management |
| `CFG_Ukraine_Knowledge_Base.md` | Markdown knowledge base |
| `CFG_Ukraine_Knowledge_Base_v3.json` | Structured JSON data |
| `SALIC_Chat_Interface_v4.html` | Web UI |

## Setup

### 1. Install Dependencies

```bash
pip install -r requirements.txt
```

### 2. Configure Environment

Copy `.env.template` to `.env` and fill in your credentials:

```bash
cp .env.template .env
```

Required settings:
- `AZURE_OPENAI_ENDPOINT` - Your Azure OpenAI endpoint
- `AZURE_OPENAI_API_KEY` - Your API key
- `AZURE_OPENAI_DEPLOYMENT` - Deployment name (e.g., gpt-4o)
- `FABRIC_*` - Microsoft Fabric connection details (optional)

### 3. Run the API

```bash
python api.py
```

The API will start at `http://localhost:8000`

### 4. Open the UI

Open `SALIC_Chat_Interface_v4.html` in your browser, or use the API directly.

## API Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/` | GET | Health check |
| `/health` | GET | Health check for Azure |
| `/chat` | POST | Main chat endpoint |
| `/capabilities` | GET | Agent capabilities info |

### Chat Request

```json
POST /chat
{
    "message": "What is the current ratio?",
    "session_id": "optional-session-id"
}
```

### Chat Response

```json
{
    "session_id": "uuid",
    "question": "What is the current ratio?",
    "response": "**Current Ratio: 3.47x**\n\nCFG Ukraine's current ratio...",
    "understanding": {
        "intent": "Get current ratio liquidity metric",
        "data_type": "ratios",
        "metrics": ["current ratio", "liquidity"]
    },
    "data_sources": ["knowledge_base"]
}
```

## Example Queries

The agent can answer any question about CFG Ukraine's financials:

**Financial Performance:**
- "What is CFG Ukraine's financial performance?"
- "How is revenue trending?"
- "What is the EBITDA margin?"

**Balance Sheet:**
- "What are biological assets?"
- "How much cash does CFG have?"
- "What are trade receivables?"

**Ratios & KPIs:**
- "What is the current ratio?"
- "What is the debt to equity ratio?"
- "What is ROE?"

**CAPEX:**
- "Tell me about CAPEX"
- "What about buildings and facilities?"
- "How much was spent on machinery?"

**Crops:**
- "What is the gross margin for soybean?"
- "Which crop is most profitable?"
- "What are the yields?"

## Data Sources

### Knowledge Base (Markdown)
- Company Overview
- Financial Performance (YTD June 2025)
- Balance Sheet (June 30, 2025)
- KPI Ratios
- CAPEX
- Crop Performance
- Variance Analysis

### Knowledge Base (JSON)
- Structured financial data
- Balance sheet line items
- KPI calculations
- Crop metrics

### Microsoft Fabric (Optional)
- Live transactional data
- Real-time queries

## Technology Stack

- **Python 3.12+**
- **FastAPI** - Web framework
- **Azure OpenAI** - GPT-4o for understanding and generation
- **Microsoft Fabric** - Data warehouse (optional)

## License

SALIC Internal Use Only

---

*CFG Ukraine Smart Financial Agent v5.0 - December 2025*
