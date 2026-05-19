CREATE TABLE IF NOT EXISTS books (
    isbn VARCHAR(20) PRIMARY KEY,
    title VARCHAR(255) NOT NULL,
    author VARCHAR(255),
    genre VARCHAR(100),
    year INT,
    status VARCHAR(20) DEFAULT 'available'
);

CREATE TABLE IF NOT EXISTS borrowings (
    id SERIAL PRIMARY KEY,
    user_id INTEGER REFERENCES users(id),
    isbn VARCHAR(20) REFERENCES books(isbn),
    borrow_date TIMESTAMP DEFAULT NOW(),
    due_date TIMESTAMP NOT NULL,
    return_date TIMESTAMP,
    status VARCHAR(50) DEFAULT 'borrowed',
    fine DOUBLE PRECISION DEFAULT 0.0
);

CREATE TABLE IF NOT EXISTS reservations (
    id SERIAL PRIMARY KEY,
    user_id INTEGER REFERENCES users(id),
    isbn VARCHAR(20) REFERENCES books(isbn),
    status VARCHAR(50) DEFAULT 'waiting',
    created_at TIMESTAMP DEFAULT NOW(),
    fulfilled_at TIMESTAMP
);

CREATE TABLE visits (
    id SERIAL PRIMARY KEY,
    user_id INTEGER REFERENCES users(id),
    visit_time TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS return_requests (
    id SERIAL PRIMARY KEY,
    user_id INTEGER REFERENCES users(id),
    isbn VARCHAR(20) REFERENCES books(isbn),
    borrow_id INTEGER REFERENCES borrowings(id),
    status VARCHAR(50) DEFAULT 'pending',   -- pending / approved / rejected
    created_at TIMESTAMP DEFAULT NOW(),
    approved_at TIMESTAMP
);"