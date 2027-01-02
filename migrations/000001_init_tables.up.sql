create table users (
    id serial primary key,
    email text not null unique,
    status text check (status in('ready','processing', 'proceed','failed')),
    created_at timestamptz not null, 
    updated_at timestamptz
);
create table inbox(
    event_id uuid not null, 
    user_email text not null,
    created_at timestamptz not null
);
create table outbox(
    task_id serial primary key,
    user_id int references users(id) on delete cascade,
    email text not null unique,
    status text not null check(status in('ready','processing','sent','failed')),
    processing_at timestamptz,
    created_at timestamptz default now() not null,
    attempts int not null default 0
)