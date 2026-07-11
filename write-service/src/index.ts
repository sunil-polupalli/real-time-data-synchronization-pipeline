import express from 'express';
import { Pool } from 'pg';
import cors from 'cors';

const app = express();
app.use(cors());
app.use(express.json());

const port = process.env.PORT || 8080;

const pool = new Pool({
  host: process.env.DB_HOST || 'localhost',
  port: parseInt(process.env.DB_PORT || '5432'),
  user: process.env.DB_USER || 'user',
  password: process.env.DB_PASSWORD || 'password',
  database: process.env.DB_NAME || 'products_db',
});

// Health check endpoint
app.get('/health', (req, res) => {
  res.status(200).send('OK');
});

// Create product
app.post('/api/products', async (req, res) => {
  const { name, price, category, stock } = req.body;
  try {
    const result = await pool.query(
      `INSERT INTO products (name, price, category, stock) 
       VALUES ($1, $2, $3, $4) 
       RETURNING id, name, price, category, stock, created_at AS "createdAt", updated_at AS "updatedAt", deleted_at AS "deletedAt"`,
      [name, price, category, stock]
    );
    res.status(201).json(result.rows[0]);
  } catch (error) {
    console.error('Error creating product:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// Update product
app.put('/api/products/:id', async (req, res) => {
  const { id } = req.params;
  const { name, price, category, stock } = req.body;
  try {
    const result = await pool.query(
      `UPDATE products 
       SET name = $1, price = $2, category = $3, stock = $4, updated_at = NOW() 
       WHERE id = $5 AND deleted_at IS NULL
       RETURNING id, name, price, category, stock, created_at AS "createdAt", updated_at AS "updatedAt", deleted_at AS "deletedAt"`,
      [name, price, category, stock, id]
    );
    if (result.rowCount === 0) {
      return res.status(404).json({ error: 'Product not found or deleted' });
    }
    res.status(200).json(result.rows[0]);
  } catch (error) {
    console.error('Error updating product:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

// Soft delete product
app.delete('/api/products/:id', async (req, res) => {
  const { id } = req.params;
  try {
    const result = await pool.query(
      `UPDATE products 
       SET deleted_at = NOW() 
       WHERE id = $1 AND deleted_at IS NULL`,
      [id]
    );
    if (result.rowCount === 0) {
      return res.status(404).json({ error: 'Product not found or already deleted' });
    }
    res.status(204).send();
  } catch (error) {
    console.error('Error deleting product:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

app.listen(port, () => {
  console.log(`Write service listening on port ${port}`);
});
