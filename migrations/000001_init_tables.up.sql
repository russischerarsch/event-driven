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
    user_id int references on users(id) delete on cascade,
    email text not null unique,
    status text not null check(status in('ready','processing','sent','failed')),
    created_at timestamptz default now() not null
)