"""
CFG Ukraine Financial Analytics API
FastAPI wrapper for the Smart Financial Agent v5.6
"""

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import Optional, Dict, Any, List
import uvicorn

# Import the smart agent
from smart_agent import SmartFinancialAgent

# Initialize FastAPI app
app = FastAPI(
    title="CFG Ukraine Financial Analytics API",
    description="Dual-Source RAG Agent with Microsoft Fabric + Knowledge Base",
    version="5.6"
)

# Enable CORS for local development
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Initialize the agent
agent = None

def get_agent():
    global agent
    if agent is None:
        print("🚀 Initializing Smart Financial Agent...")
        agent = SmartFinancialAgent()
        print("✅ Agent ready!")
    return agent


# Request/Response Models
class ChatRequest(BaseModel):
    message: str
    session_id: Optional[str] = None


class ChatResponse(BaseModel):
    session_id: str
    question: str
    response: str
    classification: str  # Frontend expects this field name
    data_sources: List[str]
    fabric_rows: int
    kb_sections: List[str]
    chart_type: Optional[str]
    chart_data: Optional[Dict[str, Any]]
    suggestions: List[str]
    verification: Optional[Dict[str, Any]]
    error: Optional[str]


# Health check endpoint
@app.get("/health")
async def health_check():
    """Health check endpoint for connection status."""
    try:
        agent = get_agent()
        return {
            "status": "healthy",
            "agent": "SmartFinancialAgent v5.6",
            "fabric_connected": agent.fabric is not None,
            "kb_loaded": len(agent.kb_content) > 0
        }
    except Exception as e:
        return {
            "status": "unhealthy",
            "error": str(e)
        }


# Main chat endpoint
@app.post("/chat", response_model=ChatResponse)
async def chat(request: ChatRequest):
    """
    Main chat endpoint for financial queries.
    
    Processes the query through the 5-step pipeline:
    1. UNDERSTAND - Analyze query intent
    2. RETRIEVE - Query Fabric AND Knowledge Base
    3. VERIFY - Check data relevance
    4. RESPOND - Generate answer
    5. CHART - Extract visualization data
    """
    try:
        agent = get_agent()
        
        # Process query through smart agent
        result = agent.chat(request.message, request.session_id)
        
        # Extract classification from understanding
        classification = "DESCRIPTIVE"
        if result.get("understanding"):
            classification = result["understanding"].get("analytics_type", "DESCRIPTIVE")
        
        # Format response for frontend
        response = ChatResponse(
            session_id=result.get("session_id", ""),
            question=result.get("question", request.message),
            response=result.get("response", "No response generated."),
            classification=classification,
            data_sources=result.get("data_sources", []),
            fabric_rows=result.get("fabric_rows", 0),
            kb_sections=result.get("kb_sections", []),
            chart_type=result.get("chart_type"),
            chart_data=result.get("chart_data"),
            suggestions=result.get("suggestions", []),
            verification=result.get("verification"),
            error=result.get("error")
        )
        
        return response
        
    except Exception as e:
        print(f"❌ API Error: {e}")
        import traceback
        traceback.print_exc()
        raise HTTPException(status_code=500, detail=str(e))


# Query classification endpoint (for testing)
@app.post("/classify")
async def classify_query(request: ChatRequest):
    """Classify a query without full processing."""
    try:
        agent = get_agent()
        understanding = agent._understand_query(request.message)
        return {
            "query": request.message,
            "analytics_type": understanding.get("analytics_type"),
            "intent": understanding.get("intent"),
            "metrics_needed": understanding.get("metrics_needed"),
            "fabric_query": understanding.get("fabric_query"),
            "kb_query": understanding.get("kb_query")
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# Startup event
@app.on_event("startup")
async def startup_event():
    """Initialize agent on startup."""
    print("\n" + "="*60)
    print("🚀 CFG Ukraine Financial Analytics API v5.6")
    print("="*60)
    get_agent()
    print("\n📡 API ready at http://localhost:8000")
    print("📖 Docs available at http://localhost:8000/docs")
    print("="*60 + "\n")


# Shutdown event
@app.on_event("shutdown")
async def shutdown_event():
    """Cleanup on shutdown."""
    global agent
    if agent:
        agent.close()
        print("👋 Agent closed.")


# Run the server
if __name__ == "__main__":
    uvicorn.run(
        "api:app",
        host="0.0.0.0",
        port=8000,
        reload=True,
        log_level="info"
    )