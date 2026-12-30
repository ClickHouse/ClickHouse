CREATE TABLE hits_WatchID (id UInt64, WatchID Int64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_JavaEnable (id UInt64, JavaEnable Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_Title (id UInt64, Title String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_GoodEvent (id UInt64, GoodEvent Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_EventTime (id UInt64, EventTime DateTime) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_EventDate (id UInt64, EventDate Date) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_CounterID (id UInt64, CounterID Int32) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_ClientIP (id UInt64, ClientIP Int32) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_RegionID (id UInt64, RegionID Int32) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_UserID (id UInt64, UserID Int64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_CounterClass (id UInt64, CounterClass Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_OS (id UInt64, OS Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_UserAgent (id UInt64, UserAgent Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_URL (id UInt64, URL String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_Referer (id UInt64, Referer String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_IsRefresh (id UInt64, IsRefresh Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_RefererCategoryID (id UInt64, RefererCategoryID Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_RefererRegionID (id UInt64, RefererRegionID Int32) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_URLCategoryID (id UInt64, URLCategoryID Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_URLRegionID (id UInt64, URLRegionID Int32) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_ResolutionWidth (id UInt64, ResolutionWidth Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_ResolutionHeight (id UInt64, ResolutionHeight Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_ResolutionDepth (id UInt64, ResolutionDepth Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_FlashMajor (id UInt64, FlashMajor Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_FlashMinor (id UInt64, FlashMinor Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_FlashMinor2 (id UInt64, FlashMinor2 String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_NetMajor (id UInt64, NetMajor Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_NetMinor (id UInt64, NetMinor Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_UserAgentMajor (id UInt64, UserAgentMajor Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_UserAgentMinor (id UInt64, UserAgentMinor String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_CookieEnable (id UInt64, CookieEnable Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_JavascriptEnable (id UInt64, JavascriptEnable Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_IsMobile (id UInt64, IsMobile Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_MobilePhone (id UInt64, MobilePhone Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_MobilePhoneModel (id UInt64, MobilePhoneModel String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_Params (id UInt64, Params String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_IPNetworkID (id UInt64, IPNetworkID Int32) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_TraficSourceID (id UInt64, TraficSourceID Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_SearchEngineID (id UInt64, SearchEngineID Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_SearchPhrase (id UInt64, SearchPhrase String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_AdvEngineID (id UInt64, AdvEngineID Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_IsArtifical (id UInt64, IsArtifical Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_WindowClientWidth (id UInt64, WindowClientWidth Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_WindowClientHeight (id UInt64, WindowClientHeight Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_ClientTimeZone (id UInt64, ClientTimeZone Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_ClientEventTime (id UInt64, ClientEventTime DateTime) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_SilverlightVersion1 (id UInt64, SilverlightVersion1 Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_SilverlightVersion2 (id UInt64, SilverlightVersion2 Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_SilverlightVersion3 (id UInt64, SilverlightVersion3 Int32) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_SilverlightVersion4 (id UInt64, SilverlightVersion4 Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_PageCharset (id UInt64, PageCharset String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_CodeVersion (id UInt64, CodeVersion Int32) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_IsLink (id UInt64, IsLink Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_IsDownload (id UInt64, IsDownload Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_IsNotBounce (id UInt64, IsNotBounce Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_FUniqID (id UInt64, FUniqID Int64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_OriginalURL (id UInt64, OriginalURL String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_HID (id UInt64, HID Int32) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_IsOldCounter (id UInt64, IsOldCounter Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_IsEvent (id UInt64, IsEvent Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_IsParameter (id UInt64, IsParameter Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_DontCountHits (id UInt64, DontCountHits Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_WithHash (id UInt64, WithHash Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_HitColor (id UInt64, HitColor String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_LocalEventTime (id UInt64, LocalEventTime DateTime) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_Age (id UInt64, Age Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_Sex (id UInt64, Sex Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_Income (id UInt64, Income Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_Interests (id UInt64, Interests Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_Robotness (id UInt64, Robotness Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_RemoteIP (id UInt64, RemoteIP Int32) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_WindowName (id UInt64, WindowName Int32) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_OpenerName (id UInt64, OpenerName Int32) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_HistoryLength (id UInt64, HistoryLength Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_BrowserLanguage (id UInt64, BrowserLanguage String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_BrowserCountry (id UInt64, BrowserCountry String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_SocialNetwork (id UInt64, SocialNetwork String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_SocialAction (id UInt64, SocialAction String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_HTTPError (id UInt64, HTTPError Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_SendTiming (id UInt64, SendTiming Int32) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_DNSTiming (id UInt64, DNSTiming Int32) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_ConnectTiming (id UInt64, ConnectTiming Int32) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_ResponseStartTiming (id UInt64, ResponseStartTiming Int32) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_ResponseEndTiming (id UInt64, ResponseEndTiming Int32) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_FetchTiming (id UInt64, FetchTiming Int32) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_SocialSourceNetworkID (id UInt64, SocialSourceNetworkID Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_SocialSourcePage (id UInt64, SocialSourcePage String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_ParamPrice (id UInt64, ParamPrice Int64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_ParamOrderID (id UInt64, ParamOrderID String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_ParamCurrency (id UInt64, ParamCurrency String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_ParamCurrencyID (id UInt64, ParamCurrencyID Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_OpenstatServiceName (id UInt64, OpenstatServiceName String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_OpenstatCampaignID (id UInt64, OpenstatCampaignID String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_OpenstatAdID (id UInt64, OpenstatAdID String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_OpenstatSourceID (id UInt64, OpenstatSourceID String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_UTMSource (id UInt64, UTMSource String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_UTMMedium (id UInt64, UTMMedium String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_UTMCampaign (id UInt64, UTMCampaign String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_UTMContent (id UInt64, UTMContent String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_UTMTerm (id UInt64, UTMTerm String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_FromTag (id UInt64, FromTag String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_HasGCLID (id UInt64, HasGCLID Int16) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_RefererHash (id UInt64, RefererHash Int64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_URLHash (id UInt64, URLHash Int64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE hits_CLID (id UInt64, CLID Int32) ENGINE = MergeTree ORDER BY id;

CREATE VIEW hits AS
SELECT
    WatchID,
    JavaEnable,
    Title,
    GoodEvent,
    EventTime,
    EventDate,
    CounterID,
    ClientIP,
    RegionID,
    UserID,
    CounterClass,
    OS,
    UserAgent,
    URL,
    Referer,
    IsRefresh,
    RefererCategoryID,
    RefererRegionID,
    URLCategoryID,
    URLRegionID,
    ResolutionWidth,
    ResolutionHeight,
    ResolutionDepth,
    FlashMajor,
    FlashMinor,
    FlashMinor2,
    NetMajor,
    NetMinor,
    UserAgentMajor,
    UserAgentMinor,
    CookieEnable,
    JavascriptEnable,
    IsMobile,
    MobilePhone,
    MobilePhoneModel,
    Params,
    IPNetworkID,
    TraficSourceID,
    SearchEngineID,
    SearchPhrase,
    AdvEngineID,
    IsArtifical,
    WindowClientWidth,
    WindowClientHeight,
    ClientTimeZone,
    ClientEventTime,
    SilverlightVersion1,
    SilverlightVersion2,
    SilverlightVersion3,
    SilverlightVersion4,
    PageCharset,
    CodeVersion,
    IsLink,
    IsDownload,
    IsNotBounce,
    FUniqID,
    OriginalURL,
    HID,
    IsOldCounter,
    IsEvent,
    IsParameter,
    DontCountHits,
    WithHash,
    HitColor,
    LocalEventTime,
    Age,
    Sex,
    Income,
    Interests,
    Robotness,
    RemoteIP,
    WindowName,
    OpenerName,
    HistoryLength,
    BrowserLanguage,
    BrowserCountry,
    SocialNetwork,
    SocialAction,
    HTTPError,
    SendTiming,
    DNSTiming,
    ConnectTiming,
    ResponseStartTiming,
    ResponseEndTiming,
    FetchTiming,
    SocialSourceNetworkID,
    SocialSourcePage,
    ParamPrice,
    ParamOrderID,
    ParamCurrency,
    ParamCurrencyID,
    OpenstatServiceName,
    OpenstatCampaignID,
    OpenstatAdID,
    OpenstatSourceID,
    UTMSource,
    UTMMedium,
    UTMCampaign,
    UTMContent,
    UTMTerm,
    FromTag,
    HasGCLID,
    RefererHash,
    URLHash,
    CLID
FROM hits_WatchID
JOIN hits_JavaEnable USING (id)
JOIN hits_Title USING (id)
JOIN hits_GoodEvent USING (id)
JOIN hits_EventTime USING (id)
JOIN hits_EventDate USING (id)
JOIN hits_CounterID USING (id)
JOIN hits_ClientIP USING (id)
JOIN hits_RegionID USING (id)
JOIN hits_UserID USING (id)
JOIN hits_CounterClass USING (id)
JOIN hits_OS USING (id)
JOIN hits_UserAgent USING (id)
JOIN hits_URL USING (id)
JOIN hits_Referer USING (id)
JOIN hits_IsRefresh USING (id)
JOIN hits_RefererCategoryID USING (id)
JOIN hits_RefererRegionID USING (id)
JOIN hits_URLCategoryID USING (id)
JOIN hits_URLRegionID USING (id)
JOIN hits_ResolutionWidth USING (id)
JOIN hits_ResolutionHeight USING (id)
JOIN hits_ResolutionDepth USING (id)
JOIN hits_FlashMajor USING (id)
JOIN hits_FlashMinor USING (id)
JOIN hits_FlashMinor2 USING (id)
JOIN hits_NetMajor USING (id)
JOIN hits_NetMinor USING (id)
JOIN hits_UserAgentMajor USING (id)
JOIN hits_UserAgentMinor USING (id)
JOIN hits_CookieEnable USING (id)
JOIN hits_JavascriptEnable USING (id)
JOIN hits_IsMobile USING (id)
JOIN hits_MobilePhone USING (id)
JOIN hits_MobilePhoneModel USING (id)
JOIN hits_Params USING (id)
JOIN hits_IPNetworkID USING (id)
JOIN hits_TraficSourceID USING (id)
JOIN hits_SearchEngineID USING (id)
JOIN hits_SearchPhrase USING (id)
JOIN hits_AdvEngineID USING (id)
JOIN hits_IsArtifical USING (id)
JOIN hits_WindowClientWidth USING (id)
JOIN hits_WindowClientHeight USING (id)
JOIN hits_ClientTimeZone USING (id)
JOIN hits_ClientEventTime USING (id)
JOIN hits_SilverlightVersion1 USING (id)
JOIN hits_SilverlightVersion2 USING (id)
JOIN hits_SilverlightVersion3 USING (id)
JOIN hits_SilverlightVersion4 USING (id)
JOIN hits_PageCharset USING (id)
JOIN hits_CodeVersion USING (id)
JOIN hits_IsLink USING (id)
JOIN hits_IsDownload USING (id)
JOIN hits_IsNotBounce USING (id)
JOIN hits_FUniqID USING (id)
JOIN hits_OriginalURL USING (id)
JOIN hits_HID USING (id)
JOIN hits_IsOldCounter USING (id)
JOIN hits_IsEvent USING (id)
JOIN hits_IsParameter USING (id)
JOIN hits_DontCountHits USING (id)
JOIN hits_WithHash USING (id)
JOIN hits_HitColor USING (id)
JOIN hits_LocalEventTime USING (id)
JOIN hits_Age USING (id)
JOIN hits_Sex USING (id)
JOIN hits_Income USING (id)
JOIN hits_Interests USING (id)
JOIN hits_Robotness USING (id)
JOIN hits_RemoteIP USING (id)
JOIN hits_WindowName USING (id)
JOIN hits_OpenerName USING (id)
JOIN hits_HistoryLength USING (id)
JOIN hits_BrowserLanguage USING (id)
JOIN hits_BrowserCountry USING (id)
JOIN hits_SocialNetwork USING (id)
JOIN hits_SocialAction USING (id)
JOIN hits_HTTPError USING (id)
JOIN hits_SendTiming USING (id)
JOIN hits_DNSTiming USING (id)
JOIN hits_ConnectTiming USING (id)
JOIN hits_ResponseStartTiming USING (id)
JOIN hits_ResponseEndTiming USING (id)
JOIN hits_FetchTiming USING (id)
JOIN hits_SocialSourceNetworkID USING (id)
JOIN hits_SocialSourcePage USING (id)
JOIN hits_ParamPrice USING (id)
JOIN hits_ParamOrderID USING (id)
JOIN hits_ParamCurrency USING (id)
JOIN hits_ParamCurrencyID USING (id)
JOIN hits_OpenstatServiceName USING (id)
JOIN hits_OpenstatCampaignID USING (id)
JOIN hits_OpenstatAdID USING (id)
JOIN hits_OpenstatSourceID USING (id)
JOIN hits_UTMSource USING (id)
JOIN hits_UTMMedium USING (id)
JOIN hits_UTMCampaign USING (id)
JOIN hits_UTMContent USING (id)
JOIN hits_UTMTerm USING (id)
JOIN hits_FromTag USING (id)
JOIN hits_HasGCLID USING (id)
JOIN hits_RefererHash USING (id)
JOIN hits_URLHash USING (id)
JOIN hits_CLID USING (id);
