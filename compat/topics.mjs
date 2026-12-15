// Creates a topic on the broker with a real, unmodified Kafka client (kafkajs)
// and reads it back.
//
//   node topics.mjs                    uses 127.0.0.1:9092
//   node topics.mjs 127.0.0.1:9093     another address
import { Kafka, logLevel } from 'kafkajs'

const address = process.argv[2] ?? '127.0.0.1:9092'
const topic = `compat-kafkajs-${Date.now()}` // a new name on every run

const kafka = new Kafka({
  clientId: 'compat-check',
  brokers: [address],
  logLevel: logLevel.NOTHING,
  retry: { retries: 0 }, // fail right away instead of retrying
})
const admin = kafka.admin()

function check(ok, what) {
  console.log(`${ok ? 'OK    ' : 'FAILED'} ${what}`)
  if (!ok) process.exitCode = 1
}

try {
  await admin.connect()

  // createTopics returns true if it made the topic and false if the broker
  // said the topic already exists.
  const first = await admin.createTopics({ topics: [{ topic, numPartitions: 3 }] })
  check(first === true, `created ${topic} with 3 partitions`)
  const second = await admin.createTopics({ topics: [{ topic, numPartitions: 3 }] })
  check(second === false, 'creating it again says it already exists')

  check((await admin.listTopics()).includes(topic), 'the topic is in the list of topics')

  const { topics } = await admin.fetchTopicMetadata({ topics: [topic] })
  const partitions = topics[0].partitions
  check(partitions.length === 3, 'it has 3 partitions')
  check(partitions.every((p) => p.leader >= 0), 'every partition has a leader')

  await admin.disconnect()
} catch (error) {
  console.error(`FAILED ${error.message}`)
  process.exit(1)
}
