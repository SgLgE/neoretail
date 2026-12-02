-- Dimension canal de vente (Type 0, statique) : permet de comparer magasin et canaux en ligne.
select
    {{ surrogate_key('channel') }} as channel_key,
    channel,
    channel_label,
    channel_group,
    is_own_channel
from (values
    ('store',       'Magasin',     'physique', true),
    ('web',         'Site web',    'digital',  true),
    ('mobile',      'App mobile',  'digital',  true),
    ('marketplace', 'Marketplace', 'digital',  false)
) as t(channel, channel_label, channel_group, is_own_channel)
