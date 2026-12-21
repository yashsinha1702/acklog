// Runs consumers in a group with a real, unmodified Kafka client (kafkajs) and
// checks that the broker shares the partitions out between them.
//
//   node groups.mjs                    uses 127.0.0.1:9092
//   node groups.mjs 127.0.0.1:9093     another address
import { Kafka, logLevel } from 'kafkajs'

const address = process.argv[2] ?? '127.0.0.1:9092'
const topic = `compat-groups-kafkajs-${Date.now()}` // a new name on every run
const groupId = `${topic}-group`
const partitions = 4

const kafka = new Kafka({ clientId: 'compat-check', brokers: [address], logLevel: logLevel.NOTHING })
const admin = kafka.admin()
const producer = kafka.producer()

function check(ok, what) {
  console.log(`${ok ? 'OK    ' : 'FAILED'} ${what}`)
  if (!ok) process.exitCode = 1
}

// until waits for something to become true, and gives up after 30 seconds.
async function until(condition, what) {
  const giveUpAt = Date.now() + 30000
  while (!condition()) {
    if (Date.now() > giveUpAt) throw new Error(`gave up waiting for ${what}`)
    await new Promise((resolve) => setTimeout(resolve, 50))
  }
}

// startConsumer adds a consumer to the group. It keeps track of the
// partitions the consumer was given and the messages it read.
async function startConsumer(name) {
  const consumer = kafka.consumer({
    groupId,
    // Short times, so that the check does not take minutes.
    sessionTimeout: 10000,
    rebalanceTimeout: 15000,
    heartbeatInterval: 500,
    maxWaitTimeInMs: 500,
  })
  const state = { name, consumer, assigned: [], read: [] }
  consumer.on(consumer.events.GROUP_JOIN, ({ payload }) => {
    state.assigned = [...(payload.memberAssignment[topic] ?? [])].sort()
  })
  await consumer.connect()
  await consumer.subscribe({ topics: [topic], fromBeginning: true })
  await consumer.run({
    eachMessage: async ({ partition, message }) => {
      state.read.push(`${partition}/${message.offset}/${message.value}`)
    },
  })
  return state
}

// send puts `count` messages into every partition.
let sent = 0
async function send(count) {
  const messages = []
  for (let partition = 0; partition < partitions; partition++) {
    for (let i = 0; i < count; i++) messages.push({ partition, value: `message ${sent++}` })
  }
  await producer.send({ topic, messages })
}

try {
  await admin.connect()
  await admin.createTopics({ topics: [{ topic, numPartitions: partitions }] })
  await producer.connect()
  await send(10)

  // One consumer: it gets every partition and reads everything.
  const first = await startConsumer('first')
  await until(() => first.read.length >= 40, 'the first consumer to read 40 messages')
  check(first.assigned.join() === '0,1,2,3', 'a consumer alone in its group is given all 4 partitions')
  check(new Set(first.read).size === 40 && first.read.length === 40, 'it reads all 40 messages, each one once')

  // A second consumer joins: the partitions are shared out again.
  const second = await startConsumer('second')
  await until(() => first.assigned.length === 2 && second.assigned.length === 2, 'both consumers to have 2 partitions')
  const together = [...first.assigned, ...second.assigned].sort().join()
  check(together === '0,1,2,3', `with two consumers each is given 2 partitions (${first.assigned} and ${second.assigned})`)

  await send(10)
  await until(() => first.read.length + second.read.length >= 80, 'the two consumers to read 80 messages')
  const all = [...first.read, ...second.read]
  check(new Set(all).size === 80 && all.length === 80, 'together they read all 80 messages, each one once')
  check(second.read.length === 20, 'the second consumer starts where the first one had got to, and reads only new messages')

  // The second consumer leaves: the first one takes its partitions back.
  await second.consumer.disconnect()
  await until(() => first.assigned.length === 4, 'the first consumer to have all partitions again')
  check(true, 'when a consumer leaves, the other one is given its partitions')

  // What the group has committed is where each partition ends.
  await send(5)
  await until(() => first.read.length + second.read.length >= 100, 'all 100 messages to be read')
  await first.consumer.disconnect()
  const committed = await admin.fetchOffsets({ groupId, topics: [topic] })
  const offsets = committed[0].partitions.map((p) => Number(p.offset))
  check(offsets.length === 4 && offsets.every((offset) => offset === 25), `the group has committed offset 25 for every partition (${offsets})`)

  // A new consumer in the same group carries on from there.
  const third = await startConsumer('third')
  await until(() => third.assigned.length === 4, 'the third consumer to be given the partitions')
  await send(1)
  await until(() => third.read.length >= 4, 'the third consumer to read the 4 new messages')
  await new Promise((resolve) => setTimeout(resolve, 1000)) // anything it should not read would have come by now
  check(third.read.length === 4, 'a consumer that joins the group later reads only what the group has not read yet')
  await third.consumer.disconnect()

  await producer.disconnect()
  await admin.disconnect()
} catch (error) {
  console.error(`FAILED ${error.message}`)
  process.exit(1)
}
