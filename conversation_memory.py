"""
Conversation Memory for CFG Ukraine Financial Analytics Agent
Stores conversation turns and enables context-aware follow-up questions.

Version: 5.1 (Fixed add_turn method signature)
"""
from abc import ABC, abstractmethod
from datetime import datetime
from typing import Dict, List, Optional, Any


class ConversationMemory(ABC):
    """
    Abstract base class for conversation memory storage.
    Stores conversation turns and enables context-aware follow-up questions.
    """
    
    def __init__(self, max_turns: int = 10):
        self.max_turns = max_turns
    
    @abstractmethod
    def add_turn(
        self,
        session_id: str,
        **kwargs
    ):
        """Add a conversation turn. Accepts flexible keyword arguments."""
        raise NotImplementedError
    
    @abstractmethod
    def get_context(self, session_id: str, num_turns: int = 5) -> List[Dict]:
        raise NotImplementedError
    
    @abstractmethod
    def clear_session(self, session_id: str):
        raise NotImplementedError


class InMemoryStore(ConversationMemory):
    """
    Simple in-memory conversation store.
    Good for demos and testing. Data is lost when the application restarts.
    """
    
    def __init__(self, max_turns: int = 10):
        super().__init__(max_turns)
        self.sessions: Dict[str, List[Dict]] = {}
    
    def add_turn(
        self,
        session_id: str,
        # Support both old and new calling conventions
        user_query: str = None,
        classification: str = None,
        sql: str = None,
        response: str = None,
        data_summary: dict = None,
        # New convention (role/content based)
        role: str = None,
        content: str = None,
        **kwargs  # Accept any additional keyword arguments
    ):
        """
        Add a conversation turn to the session.
        
        Supports two calling conventions:
        1. Old: add_turn(session_id, user_query, classification, sql, response, data_summary)
        2. New: add_turn(session_id, role="user", content="message")
        """
        if session_id not in self.sessions:
            self.sessions[session_id] = []
        
        # Handle new role/content convention
        if role is not None and content is not None:
            turn = {
                "timestamp": datetime.utcnow().isoformat(),
                "role": role,
                "content": content,
                # Include any extra kwargs
                **kwargs
            }
        # Handle old convention
        else:
            turn = {
                "timestamp": datetime.utcnow().isoformat(),
                "user_query": user_query,
                "classification": classification or "UNKNOWN",
                "sql": sql or "",
                "response": (response[:500] if response else ""),  # Truncate for memory efficiency
                "data_summary": data_summary or {},
                # Include any extra kwargs
                **kwargs
            }
        
        self.sessions[session_id].append(turn)
        
        # Keep only the last max_turns
        if len(self.sessions[session_id]) > self.max_turns:
            self.sessions[session_id] = self.sessions[session_id][-self.max_turns:]
    
    def get_context(self, session_id: str, num_turns: int = 5) -> List[Dict]:
        """Get the last num_turns from the session."""
        if session_id not in self.sessions:
            return []
        return self.sessions[session_id][-num_turns:]
    
    def get_history(self, session_id: str, max_turns: int = 5) -> List[Dict]:
        """Alias for get_context - Get the last max_turns from the session."""
        return self.get_context(session_id, max_turns)
    
    def get_last_turn(self, session_id: str) -> Optional[Dict]:
        """Get the most recent turn from the session."""
        if session_id not in self.sessions or len(self.sessions[session_id]) == 0:
            return None
        return self.sessions[session_id][-1]
    
    def clear_session(self, session_id: str):
        """Clear all turns for a session."""
        if session_id in self.sessions:
            del self.sessions[session_id]
    
    def get_session_summary(self, session_id: str) -> str:
        """Get a text summary of the conversation for context."""
        turns = self.get_context(session_id)
        if not turns:
            return "No previous conversation."
        
        summary_parts = []
        for i, turn in enumerate(turns, 1):
            # Handle both old and new formats
            if "role" in turn:
                role = turn["role"]
                content = turn.get("content", "")[:100]
                summary_parts.append(f"Turn {i} ({role}): {content}...")
            else:
                classification = turn.get("classification", "UNKNOWN")
                query = turn.get("user_query", "")[:100]
                summary_parts.append(
                    f"Turn {i}: User asked about {classification.lower()} analytics: '{query}...'"
                )
        
        return "\n".join(summary_parts)
    
    def get_conversation_history(self, session_id: str) -> List[Dict]:
        """Get full conversation history for a session (formatted for chat)."""
        turns = self.get_context(session_id, num_turns=self.max_turns)
        history = []
        
        for turn in turns:
            if "role" in turn:
                history.append({
                    "role": turn["role"],
                    "content": turn.get("content", "")
                })
            else:
                # Convert old format to chat format
                if turn.get("user_query"):
                    history.append({
                        "role": "user",
                        "content": turn["user_query"]
                    })
                if turn.get("response"):
                    history.append({
                        "role": "assistant", 
                        "content": turn["response"]
                    })
        
        return history


class CosmosDBStore(ConversationMemory):
    """
    Azure Cosmos DB conversation store.
    For production use - persistent storage across application restarts.
    
    Prerequisites:
    - pip install azure-cosmos
    - Cosmos DB account with a database and container created
    """
    
    def __init__(
        self,
        endpoint: str,
        key: str,
        database_name: str = "agent_memory",
        container_name: str = "conversations",
        max_turns: int = 10
    ):
        super().__init__(max_turns)
        
        try:
            from azure.cosmos import CosmosClient, PartitionKey
            
            self.client = CosmosClient(endpoint, key)
            self.database = self.client.create_database_if_not_exists(database_name)
            self.container = self.database.create_container_if_not_exists(
                id=container_name,
                partition_key=PartitionKey(path="/session_id"),
                offer_throughput=400
            )
        except ImportError:
            raise ImportError("azure-cosmos package required. Install with: pip install azure-cosmos")
    
    def add_turn(
        self,
        session_id: str,
        user_query: str = None,
        classification: str = None,
        sql: str = None,
        response: str = None,
        data_summary: dict = None,
        role: str = None,
        content: str = None,
        **kwargs
    ):
        """Add a conversation turn to Cosmos DB."""
        import uuid as uuid_module
        
        # Handle new role/content convention
        if role is not None and content is not None:
            turn = {
                "id": str(uuid_module.uuid4()),
                "session_id": session_id,
                "timestamp": datetime.utcnow().isoformat(),
                "role": role,
                "content": content,
                **kwargs
            }
        else:
            turn = {
                "id": str(uuid_module.uuid4()),
                "session_id": session_id,
                "timestamp": datetime.utcnow().isoformat(),
                "user_query": user_query,
                "classification": classification or "UNKNOWN",
                "sql": sql or "",
                "response": (response[:500] if response else ""),
                "data_summary": data_summary or {},
                **kwargs
            }
        
        self.container.create_item(turn)
        
        # Clean up old turns if exceeding max
        self._cleanup_old_turns(session_id)
    
    def _cleanup_old_turns(self, session_id: str):
        """Remove old turns exceeding max_turns."""
        query = f"""
            SELECT * FROM c 
            WHERE c.session_id = '{session_id}' 
            ORDER BY c.timestamp DESC
        """
        
        items = list(self.container.query_items(query, enable_cross_partition_query=True))
        
        if len(items) > self.max_turns:
            for item in items[self.max_turns:]:
                self.container.delete_item(item["id"], partition_key=session_id)
    
    def get_context(self, session_id: str, num_turns: int = 5) -> List[Dict]:
        """Get recent turns from Cosmos DB."""
        query = f"""
            SELECT * FROM c 
            WHERE c.session_id = '{session_id}' 
            ORDER BY c.timestamp DESC 
            OFFSET 0 LIMIT {num_turns}
        """
        
        items = list(self.container.query_items(query, enable_cross_partition_query=True))
        
        # Reverse to get chronological order
        return list(reversed(items))
    
    def get_last_turn(self, session_id: str) -> Optional[Dict]:
        """Get the most recent turn."""
        context = self.get_context(session_id, num_turns=1)
        return context[0] if context else None
    
    def clear_session(self, session_id: str):
        """Clear all turns for a session from Cosmos DB."""
        query = f"SELECT c.id FROM c WHERE c.session_id = '{session_id}'"
        
        items = list(self.container.query_items(query, enable_cross_partition_query=True))
        
        for item in items:
            self.container.delete_item(item["id"], partition_key=session_id)
    
    def get_session_summary(self, session_id: str) -> str:
        """Get a text summary of the conversation for context."""
        turns = self.get_context(session_id)
        if not turns:
            return "No previous conversation."
        
        summary_parts = []
        for i, turn in enumerate(turns, 1):
            if "role" in turn:
                role = turn["role"]
                content = turn.get("content", "")[:100]
                summary_parts.append(f"Turn {i} ({role}): {content}...")
            else:
                classification = turn.get("classification", "UNKNOWN")
                query = turn.get("user_query", "")[:100]
                summary_parts.append(
                    f"Turn {i}: User asked about {classification.lower()} analytics: '{query}...'"
                )
        
        return "\n".join(summary_parts)


def get_memory_store(
    use_cosmos: bool = False,
    cosmos_config: dict = None,
    max_turns: int = 10
) -> ConversationMemory:
    """
    Factory function to get the appropriate memory store.
    
    Args:
        use_cosmos: If True, use Cosmos DB. Otherwise, use in-memory store.
        cosmos_config: Configuration dict with 'endpoint' and 'key' for Cosmos DB.
        max_turns: Maximum number of turns to keep in memory.
    
    Returns:
        ConversationMemory instance
    """
    if use_cosmos:
        if not cosmos_config:
            raise ValueError("cosmos_config required when use_cosmos=True")
        return CosmosDBStore(
            endpoint=cosmos_config["endpoint"],
            key=cosmos_config["key"],
            database_name=cosmos_config.get("database", "agent_memory"),
            container_name=cosmos_config.get("container", "conversations"),
            max_turns=max_turns
        )
    else:
        return InMemoryStore(max_turns=max_turns)


# =============================================================================
# EXAMPLE USAGE
# =============================================================================

if __name__ == "__main__":
    # Test the in-memory store with both conventions
    memory = InMemoryStore()
    session_id = "test-session-001"
    
    # Test old convention
    memory.add_turn(
        session_id=session_id,
        user_query="What were G&A expenses in Q4 2024?",
        classification="DESCRIPTIVE",
        sql="SELECT ... FROM ...",
        response="The G&A expenses for Q4 2024 were $27,584.64...",
        data_summary={"total": 27584.64, "period": "Q4 2024"}
    )
    
    # Test new convention
    memory.add_turn(
        session_id=session_id,
        role="user",
        content="What is CFG Ukraine's financial performance?"
    )
    
    memory.add_turn(
        session_id=session_id,
        role="assistant",
        content="CFG Ukraine is performing well with strong revenue growth..."
    )
    
    # Retrieve context
    context = memory.get_context(session_id)
    print(f"Session has {len(context)} turns")
    
    for turn in context:
        print(f"  - {turn}")
    
    print("\nSession Summary:")
    print(memory.get_session_summary(session_id))
    
    print("\nConversation History:")
    print(memory.get_conversation_history(session_id))