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