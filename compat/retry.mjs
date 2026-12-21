// Checks that the broker stores each message once, even when the producer has
// to send it twice. The client is kafkajs.
//
// The messages go through a proxy that loses one in three of the broker's
// answers (lossy_proxy.py, which this check runs), so the producer sends those
// batches again. With "idempotent" the producer numbers its batches and the
// broker can tell that it has seen them. The same is then done without it, to
// show what the numbering prevents.
//
// The broker has to send its clients to the proxy:
//
//   ./acklog -advertise 127.0.0.1:9093
//   node retry.mjs                                    the broker is at 127.0.0.1:9092, the proxy goes on 127.0.0.1:9093
//   node retry.mjs 127.0.0.1:9092 127.0.0.1:9093      the same, spelled out
import { spawn } from 'node:child_process'
import { fileURLToPath } from 'node:url'
import { Kafka, logLevel } from 'kafkajs'

const brokerAddress = process.argv[2] ?? '127.0.0.1:9092'
const proxyAddress = process.argv[3] ?? '127.0.0.1:9093'
const values = Array.from({ length: 300 }, (_, number) => `message-${String(number).padStart(3, '0')}`)

function check(ok, what) {
  console.log(`${ok ? 'OK    ' : 'FAILED'} ${what}`)
  if (!ok) process.exitCode = 1
}

const pause = (milliseconds) => new Promise((resolve) => setTimeout(resolve, milliseconds))

// Run the proxy, and count the lines it prints: one for every answer it loses.
let lost = 0
let proxyIsUp
const proxyStarted = new Promise((resolve) => (proxyIsUp = resolve))
const proxy = spawn(process.env.PYTHON ?? 'python3',
  [fileURLToPath(new URL('lossy_proxy.py', import.meta.url)), proxyAddress, brokerAddress],
  { stdio: ['ignore', 'pipe', 'inherit'] })
proxy.stdout.setEncoding('utf8').on('data', (text) => {
  for (const line of text.split('\n')) {
    if (line.startsWith('listening')) proxyIsUp()
    if (line.startsWith('lost')) lost++
  }
})
proxy.on('exit', () => proxyIsUp()) // it could not start: the connection below fails and says why

const kafka = new Kafka({
  clientId: 'compat-check',
  brokers: [proxyAddress],
  logLevel: logLevel.NOTHING,
  retry: { initialRetryTime: 20 }, // lost connections are the point of this check: come back from them quickly
})
const admin = kafka.admin()

// send puts every value into the topic, 5 at a time, and returns the offset
// that the producer was told for each value.
async function send(topic, numbered) {
  const producer = numbered
    ? kafka.producer({ idempotent: true, maxInFlightRequests: 1 })
    : kafka.producer({ retry: { retries: 100 } })
  await producer.connect()

  const told = new Map()
  for (let start = 0; start < values.length; start += 5) {
    const batch = values.slice(start, start + 5)
    const [result] = await producer.send({ topic, messages: batch.map((value) => ({ value, partition: 0 })) })
    batch.forEach((value, i) => told.set(value, Number(result.baseOffset) + i))
  }
  await producer.disconnect()
  return told
}

// read returns the values that the partition of each topic holds, in order.
// kafkajs only reads as part of a consumer group.
async function read(topics) {
  const stored = new Map(topics.map((topic) => [topic, []]))
  let expected = 0
  for (const topic of topics) expected += Number((await admin.fetchTopicOffsets(topic))[0].high)

  const consumer = kafka.consumer({ groupId: `${topics[0]}-group`, maxWaitTimeInMs: 500 })
  await consumer.connect()
  await consumer.subscribe({ topics, fromBeginning: true })
  await consumer.run({ eachMessage: async ({ topic, message }) => stored.get(topic).push(String(message.value)) })

  const giveUpAt = Date.now() + 30000
  const count = () => [...stored.values()].reduce((sum, list) => sum + list.length, 0)
  while (count() < expected && Date.now() < giveUpAt) await pause(50)
  await consumer.disconnect()
  return stored
}

try {
  await proxyStarted
  await admin.connect()
  const { brokers } = await admin.describeCluster()
  if (brokers.map((broker) => `${broker.host}:${broker.port}`).join() !== proxyAddress) {
    throw new Error(`The broker does not send its clients to the proxy. Start it with: -advertise ${proxyAddress}`)
  }

  const stamp = Date.now() // new topic names on every run
  const withNumbers = `retry-kafkajs-numbered-${stamp}`
  const withoutNumbers = `retry-kafkajs-plain-${stamp}`
  await admin.createTopics({ topics: [{ topic: withNumbers, numPartitions: 1 }, { topic: withoutNumbers, numPartitions: 1 }] })

  const told = await send(withNumbers, true)
  await pause(200) // let the proxy's last lines arrive
  const lostWithNumbers = lost
  await send(withoutNumbers, false)
  await pause(200)
  const lostWithoutNumbers = lost - lostWithNumbers
  const stored = await read([withNumbers, withoutNumbers])

  // With numbered batches.
  const numbered = stored.get(withNumbers)
  check(lostWithNumbers > 0, `the proxy lost ${lostWithNumbers} of the broker's answers, so the producer had to send those batches again`)
  check(numbered.join() === values.join(), `the partition holds each of the ${values.length} messages once, in the order they were sent`)
  check(numbered.every((value, offset) => told.get(value) === offset), 'every message is at the offset that the producer was told')

  // Without them, for comparison.
  const plain = stored.get(withoutNumbers)
  check(values.every((value) => plain.includes(value)), 'without numbered batches, no message is missing either')
  check(lostWithoutNumbers > 0 && plain.length > values.length,
    `but after ${lostWithoutNumbers} lost answers the partition holds ${plain.length} messages instead of ${values.length}: some are there more than once`)

  await admin.disconnect()
} catch (error) {
  console.error(`FAILED ${error.message}`)
  process.exitCode = 1
}
proxy.kill()
process.exit() // without waiting for connections that an error may have left open
