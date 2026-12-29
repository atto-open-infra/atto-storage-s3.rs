# Offline ATTOOBJ1 migration

Freeze writers and readers. Retain the original bucket and a trusted inventory of keys, raw bytes and versions. Use a new empty bucket with exclusive access. For each legacy object call `import_legacy(&mut destination, key, raw_bytes)` using the original key. Import immutable payloads first and manifests last. Supply original raw bytes even when the first bytes resemble a header. Never auto-detect mixed formats.

On interruption repeat the same inventory. A different destination value fails closed. Before switching, verify inventory completeness, restore all manifests and check application state. Invalidate old version tokens. Keep writers frozen until routing and fencing have switched together. Roll back routing only before accepting new writes. After accepting writes, reconcile history first. This helper handles individual objects. Inventory, quiescence and coordinated cutover remain operator responsibilities.
