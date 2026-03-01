package com.stitch80.kafka

import com.stitch80.config.KafkaConfig
import com.stitch80.config.TopicConfig
import mu.KotlinLogging
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.admin.NewTopic
import java.util.*
import org.apache.kafka.common.config.TopicConfig as KafkaTopicConfig

/**
 * Ensures all required Kafka topics exist before the producer starts streaming.
 *
 * On startup it:
 *   1. Fetches the list of existing topics from the broker.
 *   2. Compares against the required topic list derived from config.
 *   3. Creates any missing topics with the configured partitions, replication factor,
 *      retention and cleanup policy.
 *
 * Topics that already exist are left untouched (no alter, no error).
 */
class KafkaTopicManager(private val config: KafkaConfig) {

    companion object {
        private val logger = KotlinLogging.logger {}
    }

    private fun buildAdminClient(): AdminClient {
        val props = Properties().apply {
            put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers)
        }
        return AdminClient.create(props)
    }

    /**
     * Checks which topics from [requiredTopics] are missing and creates them.
     * Blocks until all AdminClient operations complete.
     */
    fun ensureTopicsExist(requiredTopics: List<String>) {
        logger.info { "Checking Kafka topics — required: $requiredTopics" }

        buildAdminClient().use { admin ->
            val existingTopics: Set<String> = admin.listTopics().names().get().toSet()
            val missing = requiredTopics.filterNot { it in existingTopics }

            if (missing.isEmpty()) {
                logger.info { "All ${requiredTopics.size} topics already exist, nothing to create" }
                return
            }

            logger.info { "Creating ${missing.size} missing topic(s): $missing" }
            val newTopics = missing.map { topicName -> buildNewTopic(topicName, config.topicConfig) }

            val results = admin.createTopics(newTopics)

            // Wait for each creation and log individually so partial failures are visible
            var successCount = 0
            var failCount = 0
            for (topicName in missing) {
                try {
                    val future = results.values()[topicName]
                        ?: throw IllegalStateException("No result returned for topic '$topicName'")
                    future.get() // blocks until created; throws on failure (returns Void/null on success)
                    logger.info { "Created topic '$topicName'" }
                    successCount++
                } catch (e: Exception) {
                    logger.error(e) { "Failed to create topic '$topicName'" }
                    failCount++
                }
            }

            check(failCount <= 0) {
                "Topic provisioning failed: $failCount topic(s) could not be created. " +
                        "Check broker connectivity and permissions."
            }

            logger.info { "Topic provisioning complete — created $successCount topic(s)" }
        }
    }

    private fun buildNewTopic(name: String, cfg: TopicConfig) =
        NewTopic(name, cfg.partitions, cfg.replicationFactor).configs(
            mapOf(
                KafkaTopicConfig.RETENTION_MS_CONFIG to cfg.retentionMs.toString(),
                KafkaTopicConfig.CLEANUP_POLICY_CONFIG to cfg.cleanupPolicy,
            )
        )
}
