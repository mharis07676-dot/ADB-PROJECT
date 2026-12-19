"""Dependency graph (section 5.4):  Database -> Replica -> Node -> Site (-> Client).

FR8: "find all databases affected by a failed site or node".
Neo4j is optional. Without it the same question is answered from the relational
`replica` table, so results are identical and the project runs on PostgreSQL alone.

Neo4j query used (from the documentation):
    MATCH (n:Node {id: $nodeId})<-[:STORED_ON]-(:Replica)<-[:HAS_REPLICA]-(d:Database)
    RETURN DISTINCT d.id;
"""
from . import config, db


class PgGraph:
    backend = "postgresql"

    def databases_on_node(self, node_id):
        rows = db.all_("SELECT DISTINCT r.database_id AS id FROM replica r "
                       "WHERE r.node_id = %s ORDER BY 1", (node_id,))
        return [r["id"] for r in rows]

    def databases_on_site(self, site):
        rows = db.all_("SELECT DISTINCT r.database_id AS id FROM replica r "
                       "JOIN storage_node n ON n.node_id = r.node_id "
                       "WHERE n.site = %s ORDER BY 1", (site,))
        return [r["id"] for r in rows]

    def clients_for(self, database_ids):
        if not database_ids:
            return []
        rows = db.all_("SELECT DISTINCT client_id FROM protected_database "
                       "WHERE database_id = ANY(%s) ORDER BY 1", (database_ids,))
        return [r["client_id"] for r in rows]

    def edge_count(self):
        n = db.one("SELECT count(*) AS n FROM replica")["n"]
        return 2 * n                      # HAS_REPLICA + STORED_ON per replica

    def sync(self):
        return 0                          # the relational table is the source of truth


class Neo4jGraph:
    backend = "neo4j"

    def __init__(self, uri, user, password):
        from neo4j import GraphDatabase
        self.driver = GraphDatabase.driver(uri, auth=(user, password))
        self.driver.verify_connectivity()

    def _run(self, cypher, **params):
        with self.driver.session() as s:
            return list(s.run(cypher, **params))

    def databases_on_node(self, node_id):
        rows = self._run("MATCH (n:Node {id: $nodeId})<-[:STORED_ON]-(:Replica)"
                         "<-[:HAS_REPLICA]-(d:Database) RETURN DISTINCT d.id AS id ORDER BY id",
                         nodeId=node_id)
        return [r["id"] for r in rows]

    def databases_on_site(self, site):
        rows = self._run("MATCH (:Site {code: $site})<-[:IN_SITE]-(:Node)<-[:STORED_ON]-(:Replica)"
                         "<-[:HAS_REPLICA]-(d:Database) RETURN DISTINCT d.id AS id ORDER BY id",
                         site=site)
        return [r["id"] for r in rows]

    def clients_for(self, database_ids):
        if not database_ids:
            return []
        rows = self._run("MATCH (c:Client)-[:OWNS]->(d:Database) WHERE d.id IN $ids "
                         "RETURN DISTINCT c.id AS id ORDER BY id", ids=list(database_ids))
        return [r["id"] for r in rows]

    def edge_count(self):
        return self._run("MATCH ()-[r:HAS_REPLICA|STORED_ON]->() RETURN count(r) AS n")[0]["n"]

    def sync(self):
        """Rebuild the graph from the relational tables."""
        self._run("MATCH (n) DETACH DELETE n")
        for label in ("Database", "Replica", "Node", "Site", "Client"):
            self._run(f"CREATE CONSTRAINT {label.lower()}_id IF NOT EXISTS "
                      f"FOR (x:{label}) REQUIRE x.id IS UNIQUE") if label != "Site" else \
                self._run("CREATE CONSTRAINT site_code IF NOT EXISTS FOR (x:Site) REQUIRE x.code IS UNIQUE")
        nodes = db.all_("SELECT node_id, site FROM storage_node")
        self._run("UNWIND ['LHR','KHI','CLD'] AS s MERGE (:Site {code: s})")
        self._run("UNWIND $rows AS r MERGE (n:Node {id: r.node_id}) WITH n, r "
                  "MATCH (s:Site {code: r.site}) MERGE (n)-[:IN_SITE]->(s)", rows=nodes)
        # databases + owners in batches (server-side cursor keeps memory flat)
        total = 0
        with db.connect() as conn:
            with conn.cursor(name="graph_dbs") as cur:
                cur.itersize = 5000
                cur.execute("SELECT database_id, client_id FROM protected_database")
                while True:
                    batch = cur.fetchmany(5000)
                    if not batch:
                        break
                    self._run("UNWIND $rows AS r MERGE (c:Client {id: r[1]}) "
                              "MERGE (d:Database {id: r[0]}) MERGE (c)-[:OWNS]->(d)",
                              rows=[list(x) for x in batch])
            with conn.cursor(name="graph_reps") as cur:
                cur.itersize = 5000
                cur.execute("SELECT replica_id, database_id, node_id FROM replica")
                while True:
                    batch = cur.fetchmany(5000)
                    if not batch:
                        break
                    self._run("UNWIND $rows AS r MATCH (d:Database {id: r[1]}) MATCH (n:Node {id: r[2]}) "
                              "CREATE (rep:Replica {id: r[0]}) CREATE (d)-[:HAS_REPLICA]->(rep) "
                              "CREATE (rep)-[:STORED_ON]->(n)", rows=[list(x) for x in batch])
                    total += len(batch)
        return total


_graph = None


def get_graph():
    global _graph
    if _graph is None:
        if config.NEO4J_URI:
            try:
                _graph = Neo4jGraph(config.NEO4J_URI, config.NEO4J_USER, config.NEO4J_PASSWORD)
            except Exception as e:
                print(f"[graph] Neo4j unavailable ({e.__class__.__name__}); using PostgreSQL")
        if _graph is None:
            _graph = PgGraph()
    return _graph
