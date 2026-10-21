ALTER TABLE products ADD COLUMN seller_id UUID REFERENCES users (id);
