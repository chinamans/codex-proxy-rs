alter table session_proxy_pool_settings
    add column member_mode text not null default 'selected' check (member_mode in ('all', 'selected'));

-- 只给尚未保存过的初始配置启用全量成员；管理员保存过的空名单也有明确含义。
update session_proxy_pool_settings
set member_mode = 'all'
where singleton and revision = 1 and not enabled and binding_strategy = 'account_first'
    and max_sessions_per_proxy = 10 and idle_ttl_minutes = 30
    and not exists (select 1 from session_proxy_pool_members);
alter table session_proxy_pool_settings alter column member_mode set default 'all';

-- 全量成员随代理启停与归属即时变化；手动选入的停用代理保留在管理列表。
create view session_proxy_pool_effective_members as
select p.id as proxy_id
from outbound_proxies p
cross join session_proxy_pool_settings s
where s.singleton and not exists (select 1 from managed_ipv6_leases l where l.proxy_id = p.id)
    and ((s.member_mode = 'all' and p.enabled)
        or (s.member_mode = 'selected' and exists
            (select 1 from session_proxy_pool_members m where m.proxy_id = p.id)));
