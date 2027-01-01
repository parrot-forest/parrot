-module(test_agent_media).
-export([run/0]).

run() ->
    Document = parrot_test_vectors:agent_media(),
    {ok, Result} = parrot_agent_media:validate(Document, <<"tenant-a">>, 4102444799999),
    <<"memory:tenant-a">> = maps:get(namespace, Result),
    <<"asset-42">> = maps:get(key, Result),
    BadTenant = maps:put(<<"tenant_id">>, <<"tenant-b">>, Document),
    {error, _} = parrot_agent_media:validate(BadTenant, <<"tenant-a">>, 4102444799999),
    Media0 = maps:get(<<"media_ref">>, Document),
    Expired = maps:put(<<"expires_at_ms">>, 4102444799999, Media0),
    {error, _} = parrot_agent_media:validate(maps:put(<<"media_ref">>, Expired, Document), <<"tenant-a">>, 4102444799999),
    io:format("AGENT_MEDIA_AUTH_OK~n"),
    ok.
