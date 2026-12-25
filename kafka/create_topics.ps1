
$topics = @(
    @{ Name = "doordash.order.events"; Partitions = 6 },
    @{ Name = "doordash.payment.events"; Partitions = 3 },
    @{ Name = "doordash.customer.events"; Partitions = 3 },
    @{ Name = "doordash.driver.location"; Partitions = 6 }
)

foreach ($topic in $topics) {
    docker exec doordash-kafka `
        /opt/kafka/bin/kafka-topics.sh `
        --bootstrap-server localhost:9092 `
        --create `
        --if-not-exists `
        --topic $topic.Name `
        --partitions $topic.Partitions `
        --replication-factor 1 `
        --config retention.ms=604800000

    Write-Host "Created or verified topic: $($topic.Name)"
}
