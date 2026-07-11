import express from 'express';
import { Kafka, logLevel } from 'kafkajs';
import { MongoClient } from 'mongodb';
import cors from 'cors';

const app = express();
app.use(cors());
app.use(express.json());

const port = process.env.PORT || 8081;
const mongoUri = process.env.MONGO_URI || 'mongodb://localhost:27017';
const mongoDbName = process.env.MONGO_DB_NAME || 'products_read_db';
const kafkaBrokers = process.env.KAFKA_BROKERS ? process.env.KAFKA_BROKERS.split(',') : ['localhost:29092'];
const topic = 'pg-server.public.products';
const groupId = 'read-service-group';

const kafka = new Kafka({
  clientId: 'read-service',
  brokers: kafkaBrokers,
  logLevel: logLevel.ERROR,
});

const consumer = kafka.consumer({ groupId });
const mongoClient = new MongoClient(mongoUri);

let db: any;
let productsCollection: any;

let consumerLag = 0;
let lastProcessedOffset = 0;
let totalEventsProcessed = 0;

const eachMessageHandler = async ({ topic, partition, message }: any) => {
  if (!message.value) return;
  
  const payloadString = message.value.toString();
  const event = JSON.parse(payloadString);
  
  if (!event.payload || !event.payload.op) return;

  const op = event.payload.op;
  const data = event.payload.after || event.payload.before;
  
  const lsn = event.payload.source ? event.payload.source.lsn : 0;
  
  if (!data) return;
  
  const existingDoc = await productsCollection.findOne({ id: data.id });
  if (existingDoc && existingDoc.lsn >= lsn) {
      return;
  }

  if (op === 'c' || op === 'r' || op === 'u') {
    if (data.deleted_at != null) {
        await productsCollection.updateOne(
            { id: data.id },
            { $set: { ...data, lsn } },
            { upsert: true }
        );
    } else {
        await productsCollection.updateOne(
            { id: data.id },
            { $set: { ...data, lsn } },
            { upsert: true }
        );
    }
  } else if (op === 'd') {
    await productsCollection.deleteOne({ id: data.id });
  }

  lastProcessedOffset = parseInt(message.offset, 10);
  totalEventsProcessed++;
};

async function setup() {
  await mongoClient.connect();
  db = mongoClient.db(mongoDbName);
  productsCollection = db.collection('products');
  
  await productsCollection.createIndex({ name: 'text', category: 'text' });
  await productsCollection.createIndex({ id: 1 }, { unique: true });

  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });

  await consumer.run({ eachMessage: eachMessageHandler });
}

app.get('/api/products/search', async (req, res) => {
  const query = req.query.query;
  if (!query) {
    return res.status(400).json({ error: 'Query parameter is required' });
  }
  try {
    const products = await productsCollection.find({
        $text: { $search: query as string },
        deleted_at: { $eq: null }
    }).toArray();
    res.status(200).json(products);
  } catch (error) {
    console.error('Search error:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

app.get('/api/products/category/:category', async (req, res) => {
  const category = req.params.category;
  try {
    const products = await productsCollection.find({
        category: category,
        deleted_at: { $eq: null }
    }).toArray();
    res.status(200).json(products);
  } catch (error) {
    console.error('Category error:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

app.get('/api/sync/status', (req, res) => {
  res.status(200).json({
    consumerLag,
    lastProcessedOffset,
    totalEventsProcessed
  });
});

app.post('/api/sync/reset', async (req, res) => {
  try {
    await consumer.stop();
    const admin = kafka.admin();
    await admin.connect();
    await admin.resetOffsets({
      groupId,
      topic,
      earliest: true
    });
    await admin.disconnect();
    
    // Restart consumer
    await consumer.run({ eachMessage: eachMessageHandler });
    
    res.status(202).send();
  } catch (error) {
    console.error('Reset error:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

app.get('/health', (req, res) => {
  res.status(200).send('OK');
});

setup().then(() => {
  app.listen(port, () => {
    console.log(`Read service listening on port ${port}`);
  });
}).catch(console.error);
