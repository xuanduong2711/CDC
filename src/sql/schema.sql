CREATE TABLE GITHUB_EVENTS (
    event_id VARCHAR(50),
    event_type VARCHAR(100),
    actor_id VARCHAR(50),
    actor_login VARCHAR(255),
    repo_id VARCHAR(50),
    repo_name VARCHAR(255),
    is_public BOOLEAN,
    created_at VARCHAR(50),
    payload_json JSON
);

CREATE TABLE GITHUB_COMMITS (
    event_id VARCHAR(50),
    actor_id VARCHAR(50),
    actor_login VARCHAR(255),
    repo_id VARCHAR(50),
    repo_name VARCHAR(255),
    event_created_at VARCHAR(50),
    push_id VARCHAR(50),
    ref VARCHAR(255),
    head VARCHAR(100),
    before_sha VARCHAR(100),
    push_size INT,
    distinct_size INT,
    commit_sha VARCHAR(100),
    commit_author_name VARCHAR(255),
    commit_author_email VARCHAR(255),
    commit_message TEXT,
    commit_distinct BOOLEAN,
    commit_url TEXT
);

CREATE TABLE GITHUB_ISSUES (
    event_id VARCHAR(50),
    actor_id VARCHAR(50),
    actor_login VARCHAR(255),
    repo_id VARCHAR(50),
    repo_name VARCHAR(255),
    event_created_at VARCHAR(50),
    action VARCHAR(50),
    issue_id VARCHAR(50),
    issue_number INT,
    issue_title TEXT,
    issue_user_id VARCHAR(50),
    issue_user_login VARCHAR(255),
    issue_state VARCHAR(50),
    issue_locked BOOLEAN,
    issue_comments INT,
    issue_created_at VARCHAR(50),
    issue_updated_at VARCHAR(50),
    issue_closed_at VARCHAR(50),
    issue_url TEXT,
    issue_html_url TEXT,
    issue_body TEXT
);

CREATE TABLE GITHUB_ISSUE_COMMENTS (
    event_id VARCHAR(50),
    actor_id VARCHAR(50),
    actor_login VARCHAR(255),
    repo_id VARCHAR(50),
    repo_name VARCHAR(255),
    event_created_at VARCHAR(50),
    action VARCHAR(50),
    issue_id VARCHAR(50),
    issue_number INT,
    issue_title TEXT,
    issue_state VARCHAR(50),
    comment_id VARCHAR(50),
    comment_user_id VARCHAR(50),
    comment_user_login VARCHAR(255),
    comment_created_at VARCHAR(50),
    comment_updated_at VARCHAR(50),
    comment_url TEXT,
    comment_html_url TEXT,
    comment_body TEXT
);

CREATE TABLE GITHUB_ISSUE_LABELS (
    event_id VARCHAR(50),
    source_event_type VARCHAR(100),
    actor_id VARCHAR(50),
    actor_login VARCHAR(255),
    repo_id VARCHAR(50),
    repo_name VARCHAR(255),
    event_created_at VARCHAR(50),
    action VARCHAR(50),
    issue_id VARCHAR(50),
    issue_number INT,
    label_name VARCHAR(255),
    label_color VARCHAR(50),
    label_url TEXT
);
