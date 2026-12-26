-- Let the website read the tables behind the Gaming, Plus and Outdoors pages.
BEGIN;
SET LOCAL lock_timeout = '5s';

GRANT SELECT ON
    public.games,
    public.video_games,
    public.video_content_types,
    public.video_relationships,
    public.countries,
    public.outdoors_episodes,
    public.outdoors_episode_locations,
    public.outdoors_episode_participants,
    public.outdoors_episode_animals
TO web_reader;

COMMIT;
