param(
  [string]\$AdminBat,
  [string]\$DataDir
)
& "\$AdminBat" import --database=neo4j --delimiter="|" --high-io=true --id-type=INTEGER --read-buffer-size=128M --skip-duplicate-nodes=true --skip-bad-relationships=true --bad-tolerance=1000000 `
  --nodes=Comment     ="\$DataDir\comment_0_0.csv" `
  --nodes=Forum       ="\$DataDir\forum_0_0.csv" `
  --nodes=Person      ="\$DataDir\person_0_0.csv" `
  --nodes=Post        ="\$DataDir\post_0_0.csv" `
  --nodes=Place       ="\$DataDir\place_0_0.csv" `
  --nodes=Organisation="\$DataDir\organisation_0_0.csv" `
  --nodes=TagClass    ="\$DataDir\tagclass_0_0.csv" `
  --nodes=Tag         ="\$DataDir\tag_0_0.csv" `
  --relationships=HAS_CREATOR     ="\$DataDir\comment_hasCreator_person_0_0.csv" `
  --relationships=HAS_TAG         ="\$DataDir\comment_hasTag_tag_0_0.csv" `
  --relationships=IS_LOCATED_IN   ="\$DataDir\comment_isLocatedIn_place_0_0.csv" `
  --relationships=REPLY_OF        ="\$DataDir\comment_replyOf_comment_0_0.csv" `
  --relationships=REPLY_OF        ="\$DataDir\comment_replyOf_post_0_0.csv" `
  --relationships=CONTAINER_OF    ="\$DataDir\forum_containerOf_post_0_0.csv" `
  --relationships=HAS_MEMBER      ="\$DataDir\forum_hasMember_person_0_0.csv" `
  --relationships=HAS_MODERATOR   ="\$DataDir\forum_hasModerator_person_0_0.csv" `
  --relationships=HAS_TAG         ="\$DataDir\forum_hasTag_tag_0_0.csv" `
  --relationships=HAS_INTEREST    ="\$DataDir\person_hasInterest_tag_0_0.csv" `
  --relationships=IS_LOCATED_IN   ="\$DataDir\person_isLocatedIn_place_0_0.csv" `
  --relationships=KNOWS           ="\$DataDir\person_knows_person_0_0.csv" `
  --relationships=LIKES           ="\$DataDir\person_likes_comment_0_0.csv" `
  --relationships=LIKES           ="\$DataDir\person_likes_post_0_0.csv" `
  --relationships=STUDIES_AT      ="\$DataDir\person_studyAt_organisation_0_0.csv" `
  --relationships=WORKS_AT        ="\$DataDir\person_workAt_organisation_0_0.csv" `
  --relationships=HAS_CREATOR     ="\$DataDir\post_hasCreator_person_0_0.csv" `
  --relationships=HAS_TAG         ="\$DataDir\post_hasTag_tag_0_0.csv" `
  --relationships=IS_LOCATED_IN   ="\$DataDir\post_isLocatedIn_place_0_0.csv" `
  --relationships=IS_LOCATED_IN   ="\$DataDir\organisation_isLocatedIn_place_0_0.csv" `
  --relationships=IS_PART_OF      ="\$DataDir\place_isPartOf_place_0_0.csv" `
  --relationships=HAS_TYPE        ="\$DataDir\tag_hasType_tagclass_0_0.csv" `
  --relationships=IS_SUBCLASS_OF  ="\$DataDir\tagclass_isSubclassOf_tagclass_0_0.csv"
