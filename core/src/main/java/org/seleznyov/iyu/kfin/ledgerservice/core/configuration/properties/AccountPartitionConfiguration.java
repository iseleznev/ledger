package org.seleznyov.iyu.kfin.ledgerservice.core.configuration.properties;

public record AccountPartitionConfiguration(
    int partitionInitialAccountsCount,
    int partitionsCount,
    int partitionPagesCount,
    int initialPartitionPageAccountsCapacity,
    int maxPsl
) {

}
