#!/usr/bin/env escript
%%! -noshell
%% Consume one Agent Wire message over a length-prefixed TCP connection.

main([PortText]) ->
    Dir = filename:dirname(escript:script_name()),
    load(Dir, parrot_agent_media),
    {ok, Socket} = gen_tcp:connect({127,0,0,1}, list_to_integer(PortText),
                                   [binary, {packet, 0}, {active, false}], 10000),
    {ok, <<Size:32/big>>} = gen_tcp:recv(Socket, 4, 10000),
    true = Size > 0 andalso Size =< 8 * 1024 * 1024,
    {ok, Bytes} = gen_tcp:recv(Socket, Size, 10000),
    Envelope = json:decode(Bytes),
    Response = consume(Envelope),
    Out = iolist_to_binary(json:encode(Response)),
    ok = gen_tcp:send(Socket, <<(byte_size(Out)):32/big, Out/binary>>),
    gen_tcp:close(Socket);
main(_) ->
    erlang:error(bad_arguments).

load(Dir, Module) ->
    Source = filename:join(Dir, atom_to_list(Module) ++ ".erl"),
    {ok, Module, Binary} = compile:file(Source, [binary]),
    {module, Module} = code:load_binary(Module, Source, Binary),
    ok.

consume(Envelope) ->
    1 = maps:get(<<"version">>, Envelope),
    <<"message">> = maps:get(<<"kind">>, Envelope),
    Payload = maps:get(<<"payload">>, Envelope),
    Parts = maps:get(<<"parts">>, Payload),
    Image = find_image(Parts),
    Media = maps:get(<<"media">>, Image),
    Metadata = maps:get(<<"metadata">>, Envelope),
    Claim = maps:get(<<"media_authorization">>, Metadata),
    AuthText = maps:get(<<"Text">>, Claim),
    Document = json:decode(AuthText),
    Media = maps:get(<<"media_ref">>, Document),
    {ok, _} = parrot_agent_media:validate(Document, <<"tenant-a">>, 4102444799999),
    Envelope#{<<"request_id">> => <<"reply-beam">>,
              <<"metadata">> => Metadata#{<<"consumer">> => #{<<"Text">> => <<"beam">>}}}.

find_image([Part | Rest]) when is_map(Part) ->
    case maps:find(<<"Image">>, Part) of
        {ok, Image} -> Image;
        error -> find_image(Rest)
    end;
find_image([]) ->
    erlang:error(no_image_media_ref).
