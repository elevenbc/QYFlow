package com.qyflow.engine.runtime;
import com.qyflow.engine.graph.*;
public interface NodeHandler {
    NodeType supportedType();
    NodeResult execute(NodeSpec node, NodeContext ctx) throws Exception;
}

