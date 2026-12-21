package io.stintflow.cli.analysis;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/** The producer to consumer map of a set of definitions (SDD 4.1, sec. 4). */
public record ChoreographyGraph(List<Node> nodes, List<Edge> edges) {

    /** {@code AGENT} and {@code RESIDENT} participants come with SDD 4.7 and 4.8. */
    public enum NodeKind {
        WORKFLOW, AGENT, RESIDENT, EVENT, EXTERNAL
    }

    public enum EdgeKind {
        PRODUCES, CONSUMES, STARTS
    }

    public record Node(String id, NodeKind kind) {
    }

    public record Edge(String from, String to, EdgeKind kind) {
    }

    private static final String EXTERNAL = "external";

    public static ChoreographyGraph of(Definitions definitions, Externals externals) {
        Set<Node> nodes = new LinkedHashSet<>();
        Set<Edge> edges = new LinkedHashSet<>();
        for (Definitions.Definition definition : definitions.loaded()) {
            nodes.add(new Node(definition.id(), NodeKind.WORKFLOW));
            for (Definitions.Event event : definition.events()) {
                if (event.type() == null) {
                    continue;
                }
                nodes.add(new Node(event.type(), NodeKind.EVENT));
                edges.add(switch (event.use()) {
                    case EMIT -> new Edge(definition.id(), event.type(), EdgeKind.PRODUCES);
                    case LISTEN -> new Edge(event.type(), definition.id(), EdgeKind.CONSUMES);
                    case START -> new Edge(event.type(), definition.id(), EdgeKind.STARTS);
                });
                if (event.use() != Definitions.Use.EMIT && externals.declares(event.type())) {
                    nodes.add(new Node(EXTERNAL, NodeKind.EXTERNAL));
                    edges.add(new Edge(EXTERNAL, event.type(), EdgeKind.PRODUCES));
                }
            }
        }
        return new ChoreographyGraph(
                nodes.stream().sorted(Comparator.comparing(Node::kind).thenComparing(Node::id)).toList(),
                edges.stream().sorted(Comparator.comparing(Edge::from).thenComparing(Edge::to)
                        .thenComparing(Edge::kind)).toList());
    }

    public String toText() {
        StringBuilder text = new StringBuilder();
        for (Edge edge : edges) {
            text.append(edge.from()).append(" -[").append(label(edge)).append("]-> ").append(edge.to()).append('\n');
        }
        return text.toString();
    }

    public String toDot() {
        StringBuilder dot = new StringBuilder("digraph choreography {\n  rankdir=LR;\n");
        for (Node node : nodes) {
            dot.append("  \"").append(node.id()).append("\" [shape=")
                    .append(node.kind() == NodeKind.EVENT ? "ellipse" : "box").append("];\n");
        }
        for (Edge edge : edges) {
            dot.append("  \"").append(edge.from()).append("\" -> \"").append(edge.to())
                    .append("\" [label=\"").append(label(edge)).append("\"];\n");
        }
        return dot.append("}\n").toString();
    }

    public String toMermaid() {
        List<String> ids = new ArrayList<>(nodes.stream().map(Node::id).toList());
        StringBuilder mermaid = new StringBuilder("flowchart LR\n");
        for (int i = 0; i < nodes.size(); i++) {
            Node node = nodes.get(i);
            boolean event = node.kind() == NodeKind.EVENT;
            mermaid.append("  n").append(i).append(event ? "([\"" : "[\"").append(node.id())
                    .append(event ? "\"])" : "\"]").append('\n');
        }
        for (Edge edge : edges) {
            mermaid.append("  n").append(ids.indexOf(edge.from())).append(" -->|").append(label(edge)).append("| n")
                    .append(ids.indexOf(edge.to())).append('\n');
        }
        return mermaid.toString();
    }

    private static String label(Edge edge) {
        return edge.kind().name().toLowerCase(Locale.ROOT);
    }
}
