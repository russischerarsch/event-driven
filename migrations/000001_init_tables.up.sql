create table user (
    id serial primary key,
    email text not null,
    status text check (status in('processing', 'proceed','failed'))
    created_at timestamptz not null, 
    updated_at timestamptz,
);
create table inbox(
    event_id uuid not null, 
    user_email text not null,
    created_at timestamptz not null,
)