----------------------- 
-- simple table to count
create table public.demo_uni(rec int)
insert into public.demo_uni 
select oid from pg_type
insert into public.demo_uni 
select oid from pg_type 
insert into public.demo_uni 
select oid from pg_type 
insert into public.demo_uni 
select oid from pg_type 

-------------------
-- prep trigger table
create table public.demo_uni_trigger(run int, ts_start timestamp)
insert into public.demo_uni_trigger(run) values (0)
-- check
select * from public.demo_uni_trigger where run = 0 and ts_start is null

----------------------------
-- populate for XML export

---- XML
-- 1. Create the customers table
CREATE TABLE public.customers (
    customer_id SERIAL PRIMARY KEY,
    first_name VARCHAR(50) NOT NULL,
    last_name VARCHAR(50) NOT NULL,
    email VARCHAR(100) UNIQUE NOT NULL,
    phone VARCHAR(20),
    city VARCHAR(50),
    is_active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 2. Populate with 10 random records
INSERT INTO public.customers (first_name, last_name, email, phone, city, is_active, created_at)
SELECT 
    -- Pick a random first name
    (ARRAY['Alex', 'Maria', 'John', 'Elena', 'David', 'Sophia', 'Michael', 'Anna', 'Daniel', 'Olga'])[floor(random() * 10 + 1)],
    
    -- Pick a random last name
    (ARRAY['Smith', 'Ivanov', 'Johnson', 'Petrova', 'Brown', 'Smirnov', 'Taylor', 'Volkova', 'Miller', 'Sokolov'])[floor(random() * 10 + 1)],
    
    -- Generate a unique email using the series index 'i'
    'customer_' || i || '_' || floor(random() * 900 + 100)::text || '@example.com',
    
    -- Generate a random phone number
    '+1-555-' || lpad(floor(random() * 1000)::text, 3, '0') || '-' || lpad(floor(random() * 10000)::text, 4, '0'),
    
    -- Pick a random city
    (ARRAY['New York', 'London', 'Berlin', 'Tokyo', 'Paris', 'Toronto', 'Sydney', 'Madrid'])[floor(random() * 8 + 1)],
    
    -- Random boolean (roughly 80% true)
    (random() > 0.2),
    
    -- Random timestamp within the last 365 days
    NOW() - (random() * interval '365 days')
FROM generate_series(1, 10) AS i;



-------------------------
---- load from XML into customers_landing
-- DROP TABLE public.customers_landing;

CREATE TABLE public.customers_landing (
	customer_id serial4 NOT NULL,
	first_name varchar(50) NOT NULL,
	last_name varchar(50) NOT NULL,
	email varchar(100) NOT NULL,
	phone varchar(20) NULL,
	city varchar(50) NULL,
	is_active bool DEFAULT true NULL,
	created_at timestamp DEFAULT CURRENT_TIMESTAMP NULL,
    loaded_at timestamp DEFAULT CURRENT_TIMESTAMP NULL
);