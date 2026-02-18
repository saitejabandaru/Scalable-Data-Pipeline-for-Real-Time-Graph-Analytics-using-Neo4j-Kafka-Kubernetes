from neo4j import GraphDatabase

class Interface:
    def __init__(self, uri, user, password):
        # Initialize Neo4j driver and verify connectivity
        self._driver = GraphDatabase.driver(uri, auth=(user, password), encrypted=False)
        self._driver.verify_connectivity()

    def close(self):
        # Close the connection to the Neo4j database
        self._driver.close()

    def bfs(self, start_node, target_nodes):
        with self._driver.session() as session:
            # Drop and project the graph in GDS for BFS
            session.run("CALL gds.graph.drop('myGraph', false) YIELD graphName")
            session.run("""
                CALL gds.graph.project(
                    'myGraph',
                    'Location',
                    'TRIP'
                )
            """)

            
            query = """
            MATCH (source:Location {name: $start_node})
            CALL gds.bfs.stream('myGraph', {
                sourceNode: id(source),
                targetNodes: $target_nodes
            })
            YIELD path
            RETURN [node in nodes(path) | node.name] AS node_names
            """
            result = session.run(query, start_node=start_node, target_nodes=target_nodes)
            reachable_nodes = [record["node_names"] for record in result]
            return reachable_nodes

    def pagerank(self, max_iterations=20):
        
        with self._driver.session() as session:
            
            session.run("CALL gds.graph.drop('myGraph', false) YIELD graphName")
            session.run("""
                CALL gds.graph.project(
                    'myGraph',
                    'Location',
                    'TRIP',
                    {
                    relationshipProperties: 'fare'
                    }
                )
            """)

            # Assuming weight as fare
            # If weight was distance PageRank: {'max': {159: 3.2282486478415757}, 'min': {59: 0.18247321163950955}}
            query = """
            CALL gds.pageRank.stream('myGraph', {
                maxIterations: $max_iterations,
                dampingFactor: 0.85,
                relationshipWeightProperty: 'fare'
            })
            YIELD nodeId, score
            RETURN gds.util.asNode(nodeId).name AS location, score
            ORDER BY score DESC
            """
            result = session.run(query, max_iterations=max_iterations)
            ranks = {record["location"]: record["score"] for record in result}

            # Find nodes with max and min PageRank scores
            max_location = max(ranks, key=ranks.get)
            min_location = min(ranks, key=ranks.get)
            return {
                "max": {max_location: ranks[max_location]},
                "min": {min_location: ranks[min_location]}
            }

# Example usage
if __name__ == "__main__":
    # Initialize the interface with Neo4j connection details
    interface = Interface("neo4j://localhost:7687", "neo4j", "project1phase2")

    bfs = interface.bfs(start_node="259", target_nodes=["18", "167", "136"])
    print("BFS Result:", bfs)

    # Run PageRank
    pagerank = interface.pagerank(max_iterations=20)
    print("PageRank:", pagerank)

    # Close the interface
    interface.close()