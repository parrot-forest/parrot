-module(test_partition_layout).
-export([run/0]).

run() ->
    {ok, Raw} = file:read_file("../../protocol/vectors/partition-layout-v1.tsv"),
    Rows = [parse(Line) || Line <- binary:split(Raw, <<"\n">>, [global]),
                       Line =/= <<>>, binary:at(Line, 0) =/= $#],
    [ok = check(Row) || Row <- Rows],
    27 = parrot_partition:partition_for(partitioned, 32, 42, utf8, <<"customer-1">>, 'fnv1a-split-mix64'),
    4 = parrot_partition:partition_for(partitioned, 32, 42, utf8, <<"sensor-42">>, 'fnv1a-split-mix64'),
    <<"orders@7:00000027">> = parrot_partition:routing_key(<<"orders">>, 7, partitioned, 32, 42, utf8, <<"customer-1">>, 'fnv1a-split-mix64'),
    io:format("partition layout vectors: ~p~n", [length(Rows)]),
    ok.

parse(Line) -> list_to_tuple(binary:split(Line, <<"\t">>, [global])).

check({Name, Mode0, Layout, Revision0, Count0, Seed0, Codec0, Key, Part0, Route}) ->
    Mode = binary_to_atom(Mode0, utf8),
    Codec = case Codec0 of <<"utf8">> -> utf8; <<"length-prefixed">> -> 'length-prefixed' end,
    Revision = binary_to_integer(Revision0),
    Count = binary_to_integer(Count0),
    Seed = binary_to_integer(Seed0),
    Expected = binary_to_integer(Part0),
    Expected = parrot_partition:partition_for(Mode, Count, Seed, Codec, Key),
    Route = parrot_partition:routing_key(Layout, Revision, Mode, Count, Seed, Codec, Key),
    io:format("~s ok~n", [Name]),
    ok.
