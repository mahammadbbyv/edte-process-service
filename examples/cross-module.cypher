MERGE (system:System {urn: 'urn:system:billing_db'})
ON CREATE SET system.name = 'Billing database'
MERGE (invoice:Resource {urn: 'urn:resource:billing_db:table:invoices'})
ON CREATE SET invoice.name = 'invoices', invoice.type = 'Table'
MERGE (invoice)-[:PART_OF]->(system)
MERGE (bob:Actor {urn: 'urn:actor:intern_bob'})
MERGE (intern:Role {urn: 'urn:role:billing_intern'})
MERGE (writer:Role {urn: 'urn:role:invoice_writer'})
MERGE (bob)-[:ASSIGNED_TO]->(intern)
MERGE (intern)-[:INHERITS_FROM]->(writer)
MERGE (writer)-[:GRANTS {action: 'WRITE'}]->(invoice);
