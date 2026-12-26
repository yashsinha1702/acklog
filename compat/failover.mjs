// Checks that clients find the broker that leads, and that they carry on when
// it is killed, or cut off from the others, or when its disk hangs. The client
// is kafkajs.
//
// It has three brokers started for it (see three_brokers.py), and takes about
// three and a half minutes. The disk only hangs if there is strace on this
// computer:
//
//   go build -o acklog .                     in the folder above
//   node failover.mjs ../acklog              uses 127.0.0.1:9192 to 9194
//   node failover.mjs ../acklog 9292         other ports
import { spawn, spawnSync } from 'node:child_process'
import { createInterface } from 'node:readline'
import { fileURLToPath } from 'node:url'
import { Kafka, logLevel } from 'kafkajs'

const KILLS = 5
const CUTS = 3
const HANGS = spawnSync('strace', ['--version']).status === 0 ? 4 : 0
const program = process.argv[2]
if (!program) {
  console.log('usage: node failover.mjs ../acklog [first port]')
  process.exit(1)
}

function check(ok, what) {
  console.log(`${ok ? 'OK    ' : 'FAILED'} ${what}`)
  if (!ok) process.exitCode = 1
}

const pause = (milliseconds) => new Promise((resolve) => setTimeout(resolve, milliseconds))

// The program that has the brokers takes one command at a time, and answers
// with one line.
const brokers = spawn(process.env.PYTHON ?? 'python3',
  [fileURLToPath(new URL('three_brokers.py', import.meta.url)), program, process.argv[3] ?? '9192'],
  { stdio: ['pipe', 'pipe', 'inherit'] })
const lines = createInterface({ input: brokers.stdout })[Symbol.asyncIterator]()
const answer = async () => (await lines.next()).value ?? 'the brokers do not start'
const tell = (command) => { brokers.stdin.write(`${command}\n`); return answer() }

const started = await answer() // "broker 2 leads, and the addresses are 127.0.0.1:9192,..."
const leader = started.split(' ')[1]
const all = started.split(' ').at(-1).split(',')
const make = (brokers) => new Kafka({ clientId: 'compat-check', brokers, logLevel: logLevel.NOTHING })
const kafka = make(all)

// This client is given one address, and it is not the one of the leader.
const other = Number(leader) % 3
const admin = make([all[other]]).admin()
await admin.connect()
await admin.createTopics({ topics: [{ topic: 'messages', numPartitions: 4, replicationFactor: 3 }] })
await pause(500) // until the leader has heard from everyone
const cluster = await admin.describeCluster()
const { topics: [{ partitions }] } = await admin.fetchTopicMetadata({ topics: ['messages'] })
check(String(cluster.controller) === leader && cluster.brokers.length === 3 && partitions.length === 4 &&
  partitions.every((p) => String(p.leader) === leader && p.replicas.length === 3 && p.isr.length === 3),
`a client that only knows broker ${other + 1} creates a topic, and hears that broker ${leader} leads and all three have a copy`)

// A producer, and a group of two consumers.
const stored = new Map() // message -> when the producer heard that it is stored
const read = new Map() // message -> when somebody in the group has read it
let restarts = 0
let joins = 0 // how often a consumer has joined the group
const producer = kafka.producer({ idempotent: true, maxInFlightRequests: 1 })
await producer.connect()
const consumers = await Promise.all([1, 2].map(async () => {
  // A consumer of kafkajs looks after its group between two fetches. By default
  // a fetch takes up to 5 seconds, and it has one going at every broker.
  const consumer = kafka.consumer({ groupId: 'readers', heartbeatInterval: 1000, maxWaitTimeInMs: 500 })
  await consumer.connect()
  await consumer.subscribe({ topic: 'messages', fromBeginning: true })
  consumer.on(consumer.events.CRASH, () => restarts++)
  consumer.on(consumer.events.GROUP_JOIN, () => joins++)
  await consumer.run({
    eachMessage: async ({ message }) => {
      const number = Number(message.value.toString())
      if (!read.has(number)) read.set(number, [])
      read.get(number).push(Date.now())
    },
  })
  return consumer
}))

let sending = true
let gaveUp = 0
const producing = (async () => {
  for (let number = 0; sending; number++) {
    const message = { topic: 'messages', messages: [{ value: String(number), partition: number % 4 }] }
    while (!stored.has(number)) {
      try {
        await producer.send(message)
        stored.set(number, Date.now())
      } catch {
        gaveUp++ // it has tried six times, and then it is up to the program
      }
    }
    await pause(3)
  }
})()

function longestPause(times, since) {
  times = [since, ...times.filter((t) => t > since).sort((a, b) => a - b), Date.now()]
  return Math.max(...times.slice(1).map((t, i) => t - times[i])) / 1000
}

// A consumer of kafkajs is slow to give up on a broker that looked after its
// group. So whatever happens is put right after 5 seconds, and then the consumer
// is told that it is with the wrong broker.
await pause(6000)
joins = 0 // by now both are in the group
for (const [when, howOften, harm, repair] of [['the leader is killed', KILLS, 'kill', 'start'],
  ['the leader is cut off', CUTS, 'cut', 'mend'], ['the disk of the leader hangs', HANGS, 'hang', 'mend']]) {
  if (!howOften) {
    console.log(`SKIPPED what happens when ${when}`)
    continue
  }
  const pauses = []
  for (let i = 0; i < howOften; i++) {
    const began = Date.now()
    await tell(harm)
    await pause(5000)
    await tell(repair)
    await pause(10000)
    pauses.push([longestPause([...stored.values()], began), longestPause([...read.values()].flat(), began)])
  }
  for (const [who, i, limit] of [['the producer has to wait', 0, 8], ['the consumer group pauses', 1, 15]]) {
    const times = pauses.map((p) => p[i]).sort((a, b) => a - b)
    check(times.at(-1) < limit, `when ${when}, ${who} for ${times[0].toFixed(1)} to ${times.at(-1).toFixed(1)} seconds`)
  }
}

sending = false
await producing
for (let i = 0; i < 600 && read.size < stored.size; i++) await pause(100)
const joinedAgain = joins // they are about to leave
await Promise.all(consumers.map((consumer) => consumer.disconnect()))

// Read the topic from the beginning, with a group that nobody has used yet.
const found = [[], [], [], []]
const reader = kafka.consumer({ groupId: 'everything', maxWaitTimeInMs: 500 })
await reader.connect()
await reader.subscribe({ topic: 'messages', fromBeginning: true })
await reader.run({ eachMessage: async ({ partition, message }) => { found[partition].push(Number(message.value.toString())) } })
const count = () => found.flat().length
for (let before = -1; count() < stored.size || count() !== before; await pause(1000)) before = count()
await reader.disconnect()

const numbers = [...stored.keys()].sort((a, b) => a - b)
check(found.every((messages, p) => String(messages) === String(numbers.filter((n) => n % 4 === p))),
  `after ${KILLS} kills, ${CUTS} cuts and ${HANGS} hanging disks all ${stored.size} messages are stored, each once and in order (the producer gave up ${gaveUp} times, and was asked again)`)
const again = [...read.values()].filter((times) => times.length > 1).length
check(numbers.every((n) => read.has(n)), `the consumer group has read all of them, ${again} more than once, and its consumers joined again ${joinedAgain} times and restarted themselves ${restarts} times`)

await producer.disconnect()
await admin.disconnect()
brokers.stdin.end()
const logged = []
for (let line = await lines.next(); !line.done; line = await lines.next()) logged.push(line.value)
const others = logged.filter((line) => !line.includes('the disk has'))
check(logged.filter((line) => line.includes('has not answered')).length >= HANGS && others.length === 0,
  `the brokers have logged that a disk hangs, and nothing else ${others.slice(0, 5)}`)
