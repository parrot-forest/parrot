%% Strict Agent MediaRef authorization consumer for the shared v1 vector.
-module(parrot_agent_media).
-export([validate/3]).

validate(Document, Tenant, NowMs) when is_map(Document), is_binary(Tenant), is_integer(NowMs) ->
    try validate0(Document, Tenant, NowMs)
    catch
        error:Reason -> {error, Reason}
    end;
validate(_, _, _) -> {error, invalid_arguments}.

validate0(Document, Tenant, NowMs) ->
    exact(Document, [<<"format">>, <<"frozen">>, <<"schema_version">>, <<"tenant_id">>, <<"media_ref">>, <<"authorization">>]),
    true = maps:get(<<"format">>, Document) =:= <<"parrot-agent-media-auth-v1">>,
    true = maps:get(<<"frozen">>, Document) =:= true,
    true = maps:get(<<"schema_version">>, Document) =:= 1,
    true = Tenant =/= <<>> andalso maps:get(<<"tenant_id">>, Document) =:= Tenant,
    Media = maps:get(<<"media_ref">>, Document),
    exact(Media, [<<"source">>, <<"media_type">>, <<"size_bytes">>, <<"duration_ms">>, <<"width">>, <<"height">>, <<"checksum">>, <<"version">>, <<"expires_at_ms">>]),
    Source = maps:get(<<"source">>, Media),
    exact(Source, [<<"Reference">>]),
    Reference = maps:get(<<"Reference">>, Source),
    exact(Reference, [<<"namespace">>, <<"key">>]),
    Namespace = maps:get(<<"namespace">>, Reference),
    Key = maps:get(<<"key">>, Reference),
    true = is_binary(Namespace) andalso Namespace =:= <<"memory:", Tenant/binary>>,
    true = is_binary(Key) andalso Key =/= <<>>,
    MediaType = maps:get(<<"media_type">>, Media),
    true = is_binary(MediaType) andalso byte_size(MediaType) > 0,
    true = maps:get(<<"duration_ms">>, Media) =:= null,
    true = maps:get(<<"width">>, Media) =:= 1 andalso maps:get(<<"height">>, Media) =:= 1,
    Size = maps:get(<<"size_bytes">>, Media),
    true = is_integer(Size) andalso Size > 0 andalso Size =< 4 * 1024 * 1024,
    Checksum = maps:get(<<"checksum">>, Media),
    true = is_list(Checksum) andalso length(Checksum) =:= 32 andalso lists:all(fun(B) -> is_integer(B) andalso B >= 0 andalso B =< 255 end, Checksum),
    ChecksumHex = hex(list_to_binary(Checksum)),
    Version = maps:get(<<"version">>, Media),
    true = is_binary(Version) andalso byte_size(Version) > 0,
    Expires = maps:get(<<"expires_at_ms">>, Media),
    true = is_integer(Expires) andalso Expires > NowMs,
    Authorization = maps:get(<<"authorization">>, Document),
    exact(Authorization, [<<"tenant_id">>, <<"version">>, <<"size_bytes">>, <<"checksum_sha256">>, <<"expires_at_ms">>]),
    true = maps:get(<<"tenant_id">>, Authorization) =:= Tenant,
    true = maps:get(<<"version">>, Authorization) =:= Version,
    true = maps:get(<<"size_bytes">>, Authorization) =:= integer_to_binary(Size),
    true = maps:get(<<"expires_at_ms">>, Authorization) =:= integer_to_binary(Expires),
    true = maps:get(<<"checksum_sha256">>, Authorization) =:= ChecksumHex,
    {ok, #{tenant => Tenant, namespace => Namespace, key => Key, media_type => MediaType,
           size_bytes => Size, version => Version, checksum_sha256 => ChecksumHex,
           expires_at_ms => Expires}}.

exact(Map, Keys) when is_map(Map) ->
    true = lists:sort(maps:keys(Map)) =:= lists:sort(Keys),
    ok.

hex(Binary) ->
    iolist_to_binary([io_lib:format("~2.16.0b", [Byte]) || Byte <- binary_to_list(Binary)]).
