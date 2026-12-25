ALTER TABLE users DROP CONSTRAINT IF EXISTS users_role_check;
ALTER TABLE users ADD CONSTRAINT users_role_check CHECK (role IN ('USER', 'ADMIN', 'DEMO'));

CREATE INDEX IF NOT EXISTS idx_users_role ON users(role);
