package org.seleznyov.iyu.kfin.ledgerservice.core.snapshot;

import org.seleznyov.iyu.kfin.ledgerservice.core.hashtable.SnapshotHashTable;
import org.seleznyov.iyu.kfin.ledgerservice.core.hashtable.SnapshotLazyResizeHashTable;

import java.lang.foreign.Arena;

public class SnapshotIndexPageHolder {

    private final SnapshotHashTable pageHashTable;

    public SnapshotIndexPageHolder(Arena arena, int expectedCapacity, int maxAcceptedPsl) {
        this.pageHashTable = new SnapshotLazyResizeHashTable(
            arena,
            expectedCapacity,
            maxAcceptedPsl
        );
    }

    public SnapshotHashTable hashTable() {
        return pageHashTable;
    }
}
