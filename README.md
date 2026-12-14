# distributedCache

This is a decentralized, key-value storage engine built from scratch using pure Java NIO that forms a self-organizing,
unstructured mesh network without relying on central coordinators or structured routing tables. Instead of assigning
keys to specific nodes (like Chord or Cassandra), every node operates as an equal peer that discovers neighbors
organically and locates data across arbitrary network shapes.
