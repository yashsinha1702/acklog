// Sends messages to the broker with a real, unmodified Kafka client (kafkajs)
// and checks the offsets the broker gives them.
//
//   node produce.mjs                    uses 127.0.0.1:9092
//   node produce.mjs 127.0.0.1:9093     another address
import { Kafka, logLevel, CompressionTypes } from 'kafkajs'

const address = process.argv[2] ?? '127.0.0.1:9092'
const topic = `compat-kafkajs-${Date.now()}` // a new name on every run

const kafka = new Kafka({
  clientId: 'compat-check',
  brokers: [address],
  logLevel: logLevel.NOTHING,
  retry: { retries: 0 }, // fail right away instead of retrying
})
const admin = kafka.admin()
const producer = kafka.producer()

function check(ok, what) {
  console.log(`${ok ? 'OK    ' : 'FAILED'} ${what}`)
  if (!ok) process.exitCode = 1
}

// send puts the values into one partition and returns the offset that the
// broker gave to the first of them.
async function send(partition, values, options = {}) {
  const messages = values.map((value) => ({ value, partition }))
  const [result] = await producer.send({ topic, messages, ...options })
  return Number(result.baseOffset)
}

try {
  await admin.connect()
  await admin.createTopics({ topics: [{ topic, numPartitions: 2 }] })
  await producer.connect()

  check((await send(0, ['a', 'b', 'c'])) === 0, 'the first 3 messages in partition 0 start at offset 0')
  check((await send(0, ['d', 'e'])) === 3, 'the next 2 start at offset 3')
  check((await send(1, ['x', 'y'], { compression: CompressionTypes.GZIP })) === 0, 'partition 1 has its own offsets, and takes compressed messages')

  // With acks 0 the client does not wait for an answer, so there is no
  // offset to look at. The message after it shows that it was stored.
  await producer.send({ topic, acks: 0, messages: [{ value: 'no answer wanted', partition: 0 }] })
  check((await send(0, ['f'])) === 6, 'a message sent with acks 0 took offset 5, so the next one got 6')

  // Ask the broker where each partition ends.
  const ends = await admin.fetchTopicOffsets(topic)
  const endOf = (partition) => Number(ends.find((p) => p.partition === partition).high)
  check(endOf(0) === 7 && endOf(1) === 2, 'the broker reports 7 messages in partition 0 and 2 in partition 1')

  await producer.disconnect()
  await admin.disconnect()
  console.log(`\nTo read the messages:  python watch.py ${topic}`)
} catch (error) {
  console.error(`FAILED ${error.message}`)
  process.exit(1)
}
