import os
os.environ["FEISHU_APP_ID"] = "cli_a5eeb3ad3837100b"
os.environ["FEISHU_APP_SECRET"] = "ftLZbDJOzDxSx0xiigALNev1tgHTvR4V"
import datalibro_backend as db
file_id = "HAnLbC5Q9onX5sxisnBcsiAhnwh"
db.read_config_file(file_id)
import requests
from datetime import datetime, timedelta
import json
import pandas as pd
import numpy as np
import os
import time
import re
import gzip
from io import BytesIO
import pytz
import traceback
import datalibro_utils as du
import yaml
import tablemaster as tm
from datalibro_backend import DataSyncUtils

# 获取环境变量
# 环境变量，用于区分生产和测试环境，默认测试环境
PRODUCTION = os.getenv("PRODUCTION", "True")
# 飞书通知用户ID， 默认该脚本负责人
USER_ID = os.getenv("USER_ID", "77ffee3b")  # Harvey
# 脚本名称, 默认为当前脚本文件名
SCRIPT_NAME = os.getenv("SCRIPT_NAME", os.path.basename(__file__))
# 飞书通知群组ID， 默认data team告警组
CHAT_ID = os.getenv("CHAT_ID", "oc_cf2b38ee8b31dc089cef9637312ffa0e")
# 成功通知开关, 默认关闭
NOTIFICATION_ENABLED = os.getenv("NOTIFICATION_ENABLED", "True")

# 定义FeishuConfig类
class FeishuConfig:
    def __init__(self, app_id, app_secret):
        self.feishu_app_id = app_id
        self.feishu_app_secret = app_secret

def read_feishu_data():
    """
    读取KOL视频在线数据
    """
    # 使用现有的配置
    feishu_cfg = FeishuConfig(os.getenv("FEISHU_APP_ID", "cli_a5eeb3ad3837100b"), 
                              os.getenv("FEISHU_APP_SECRET", "ftLZbDJOzDxSx0xiigALNev1tgHTvR4V"))
    # 定义KOL视频在线数据表的Sheet Address
    # VP0Ts3pgphphbptWHU7cIdVGnMg 是 spreadsheet_token, e499a8 是 sheet_id
    sheet_address = ['VP0Ts3pgphphbptWHU7cIdVGnMg', 'e499a8!A:BJ']
    # 读取数据表
    df_data = tm.fs_read_df(sheet_address=sheet_address, feishu_cfg=feishu_cfg)
    
    # 定义预期的列名（A:BJ共62列）
    expected_headers = [
        'online link', 'Video NO.', 'Channel name', 'Product', 'Campaign', 'Campaign Name-', 
        'PIC', 'PIC-', 'Cooperation Count', 'Platform', 'Agency', 'Country', 'Follower Tier', 
        'Follower (k)', 'KOL Type', 'Content Type', 'Content Type-', 'Pet Type of channel', 
        'Final Cost', 'Online Date', 'Online Month', 'View Rate', 'Comment', 'Other Engagement', 
        'Engagement Rate', 'CPV', 'CPM', 'Code', 'Tracking Link', 'Click to', 'Sales($)', 
        'CTR', 'CVR', 'ROI', 'Comment focus', 'Reuse Consideration', 'Learning', 'Video View', 
        'AMZ Clicks', 'Users', 'Orders', 'Pet in video', 'Pet in video-', 'VO', 'VO-', 
        'Subtitle', 'Subtitle-', 'Video Length', 'Video Length-', 'Product appearance time', 
        'Product appearance time-', 'KOL appearing in the video?', 'KOL appearing in the video?-', 
        'Video Type', 'Video Type-', 'Pet-product interaction level', 'Pet-product interaction level-', 
        'Authorization', 'Authorization-', 'Tag', '动机', 'Eva'
    ]
    
    # 仅保留前62列，丢弃后续可能的脏数据列
    keep_cols = min(len(expected_headers), df_data.shape[1])
    df_data = df_data.iloc[:, :keep_cols]
    
    # 设置列名（如果读取的列数少于预期，则使用实际列数）
    if df_data.shape[1] <= len(expected_headers):
        df_data.columns = expected_headers[:df_data.shape[1]]
    else:
        df_data.columns = expected_headers + [f'Column_{i}' for i in range(len(expected_headers), df_data.shape[1])]
    
    # 去除Video NO.为空的数据行（包括空字符串和NaN）
    df_data = df_data[df_data['Video NO.'].notna() & (df_data['Video NO.'].astype(str).str.strip() != '')]
    # 重置索引
    df_data = df_data.reset_index(drop=True)
    
    print(f"成功读取飞书数据，共 {len(df_data)} 行")
    print(f"列名: {list(df_data.columns)}")
    
    return df_data

def add_time_cols(df, date_col):
    """
    添加时间维度列
    """
    date_series = pd.to_datetime(df[date_col])
    df['Day'] = date_series.dt.date
    df['Year'] = date_series.dt.strftime('%Y').astype(str)
    df['Month'] = date_series.dt.strftime('%Y-%m').astype(str)
    df['Week'] = date_series.apply(get_week_string)
    df['Quarter'] = date_series.apply(get_quarter_string)


def get_week_string(date):
    """
    获取周字符串格式
    """
    date = pd.to_datetime(date)
    previous_monday = date - pd.Timedelta(days=date.weekday())
    return previous_monday.strftime('%YW%W')


def get_quarter_string(date):
    """
    获取季度字符串格式
    """
    year = date.year
    if date.month in [1, 2, 3]:
        return f"{year}Q1"
    elif date.month in [4, 5, 6]:
        return f"{year}Q2"
    elif date.month in [7, 8, 9]:
        return f"{year}Q3"
    else:
        return f"{year}Q4"


def clean_and_transform_data(df):
    """
    数据清洗和转换函数
    清洗并转换KOL视频在线数据
    """
    # 创建副本，避免修改原始数据
    df_clean = df.copy()
    
    # 1. 处理日期格式
    if 'Online Date' in df_clean.columns:
        df_clean['Online Date'] = pd.to_datetime(df_clean['Online Date'], errors='coerce')
        df_clean = df_clean.dropna(subset=['Online Date'])  # 删除无效日期
    
    # 2. 处理数值列 - 清洗金额和百分比
    numeric_columns = ['Final Cost', 'Sales($)', 'CPV', 'CPM', 'Video View', 'AMZ Clicks', 
                       'Users', 'Orders', 'Comment', 'Other Engagement', 'Follower (k)', 
                       'View Rate', 'Engagement Rate', 'CTR', 'CVR', 'ROI', 'Cooperation Count']
    
    for col in numeric_columns:
        if col in df_clean.columns:
            # 移除美元符号、逗号、百分号等
            df_clean[col] = df_clean[col].astype(str).str.replace('$', '').str.replace(',', '').str.replace('%', '').str.strip()
            # 将异常值（无法转换为数值）置为 NaN，再统一置为 0
            df_clean[col] = pd.to_numeric(df_clean[col], errors='coerce').fillna(0)
    
    # 3. 处理文本列 - 去除前后空格
    text_columns = ['Channel name', 'Product', 'Campaign', 'Platform', 'Country', 
                    'KOL Type', 'Content Type', 'Pet Type of channel', 'Code', 'Tag']
    for col in text_columns:
        if col in df_clean.columns:
            df_clean[col] = df_clean[col].astype(str).str.strip()
            # 异常占位符标准化为真正的 NaN（大小写与常见占位符）
            df_clean[col] = df_clean[col].replace({
                '': np.nan,
                'nan': np.nan,
                'NaN': np.nan,
                'NONE': np.nan,
                'None': np.nan,
                'null': np.nan,
                'NULL': np.nan,
                'N/A': np.nan,
                'n/a': np.nan,
                '-': np.nan
            })
    
    # 4. 添加rundate列
    df_clean['rundate'] = datetime.now().strftime("%Y-%m-%d")
    
    # 5. 如果有Online Date，添加时间维度列
    if 'Online Date' in df_clean.columns:
        df_clean['date'] = df_clean['Online Date'].dt.date
        add_time_cols(df_clean, 'date')
    elif 'Online Month' in df_clean.columns:
        # 如果没有Online Date但有Online Month，使用月份第一天作为日期
        df_clean['date'] = pd.to_datetime(df_clean['Online Month'] + '-01', errors='coerce').dt.date
        add_time_cols(df_clean, 'date')
    
    # 6. 确保所有列都保留（不删除列，只清洗数据）
    
    return df_clean


def rename_columns_for_db(df: pd.DataFrame) -> pd.DataFrame:
    """
    将飞书列名重命名为数据库snake_case字段，并仅保留目标表需要的列。
    目标表：dtc.ods_wb_kol_video_online_df
    """
    rename_map = {
        'online link': 'online_link',
        'Video NO.': 'video_no',
        'Channel name': 'channel_name',
        'Product': 'product',
        'Campaign': 'campaign',
        'PIC': 'pic',
        'Cooperation Count': 'cooperation_count',
        'Platform': 'platform',
        'Agency': 'agency',
        'Country': 'country',
        'Follower Tier': 'follower_tier',
        'Follower (k)': 'follower_k',
        'KOL Type': 'kol_type',
        'Content Type': 'content_type',
        'Pet Type of channel': 'pet_type_of_channel',
        'Final Cost': 'final_cost',
        'Online Date': 'online_date',
        'Online Month': 'online_month',
        'View Rate': 'view_rate',
        'Comment': 'comment',
        'Other Engagement': 'other_engagement',
        'Engagement Rate': 'engagement_rate',
        'CPV': 'cpv',
        'CPM': 'cpm',
        'Code': 'code',
        'Tracking Link': 'tracking_link',
        'Click to': 'click_to',
        'Sales($)': 'sales_usd',
        'CTR': 'ctr',
        'CVR': 'cvr',
        'ROI': 'roi',
        'Comment focus': 'comment_focus',
        'Reuse Consideration': 'reuse_consideration',
        'Learning': 'learning',
        'Video View': 'video_view',
        'AMZ Clicks': 'amz_clicks',
        'Users': 'users',
        'Orders': 'orders',
        'Pet in video': 'pet_in_video',
        'VO': 'vo',
        'Subtitle': 'subtitle',
        'Video Length': 'video_length',
        'Product appearance time': 'product_appearance_time',
        'KOL appearing in the video?': 'kol_appearing_in_the_video',
        'Video Type': 'video_type',
        'Pet-product interaction level': 'pet_product_interaction_level',
        'Authorization': 'authorization',
        'Tag': 'tag',
        '动机': 'motive',
        'Eva': 'eva',
        # 时间维度列
        'Day': 'day',
        'Year': 'year',
        'Month': 'month',
        'Week': 'week',
        'Quarter': 'quarter',
    }

    df_renamed = df.rename(columns=rename_map).copy()

    # 仅保留目标表列（避免多余列写入失败）
    db_columns = [
        'online_link','video_no','channel_name','product','campaign',
        'pic','cooperation_count','platform','agency','country','follower_tier',
        'follower_k','kol_type','content_type','pet_type_of_channel',
        'final_cost','online_date','online_month','view_rate','comment','other_engagement',
        'engagement_rate','cpv','cpm','code','tracking_link','click_to','sales_usd',
        'ctr','cvr','roi','comment_focus','reuse_consideration','learning','video_view',
        'amz_clicks','users','orders','pet_in_video','vo',
        'subtitle','video_length','product_appearance_time',
        'kol_appearing_in_the_video',
        'video_type','pet_product_interaction_level',
        'authorization','tag','motive','eva',
        # 时间与系统列
        'day','year','month','week','quarter','rundate'
    ]

    keep = [c for c in db_columns if c in df_renamed.columns]
    return df_renamed[keep]

def google_service_account():
    """
    生成google_api_authentication
    """
    data = db.read_fs_file(file_id='LdmsbbAPiovsZNxgBPAcMloZnDf', file_type='json')
    filename = 'service_account.json'
    with open(filename, 'w') as f:
        json.dump(data, f)
    current_path = os.getcwd() + '/service_account.json'
    return current_path

def update_ods_full_load(df):
    """
    ODS 全量装载：先删除整表后直接插入全量数据
    """
    try:
        print("正在执行 ODS 全量装载（先删后插）...")
        
        # 1. 列名重命名并保留目标表字段
        df_filtered = rename_columns_for_db(df)

        # 2. 使用 tablemaster 进行先删后插
        table = tm.Manage_table("ods_wb_kol_video_online_df",tm.cfg.dtc_internal)
        table.par_del("1=1")

        # 3 插入数据
        print("开始 upload_data 装载...")
        table.upload_data(df_filtered)

        inserted_count = len(df_filtered)
        duration = 0.0
        batch_warnings = []
        
        print(f"✅ 数据更新成功: 处理 {inserted_count} 行，耗时 {duration:.2f} 秒")
        
        if batch_warnings:
            print(f"⚠️ 警告信息: {batch_warnings}")
            # 不抛出异常，只记录警告
        
        return True
        
    except Exception as e:
        print(f"❌ 更新数据到数据库失败: {str(e)}")
        import traceback
        traceback.print_exc()
        return False


def save_to_database(df):
    """
    将清洗后的数据保存到数据库（ODS 全量装载：先删后插）
    """
    return update_ods_full_load(df)


def main():
    """
    主函数：完整的数据清洗和保存流程（仿照VC脚本的方式）
    """
    try:
        # 仅保留数据清洗与保存流程
        current_path = google_service_account()
        # 1. 读取飞书数据
        print("\n📥 正在读取飞书数据...")
        df_raw = read_feishu_data()
        print(f"✅ 成功读取飞书数据，共 {len(df_raw)} 行")
        
        # 2. 数据清洗和转换
        print("\n🔄 正在进行数据清洗和转换...")
        df_cleaned = clean_and_transform_data(df_raw)
        print(f"✅ 数据清洗完成，共 {len(df_cleaned)} 行")
        
        # 3. 显示清洗后的数据样例
        print("\n📋 清洗后的数据样例：")
        print(df_cleaned.head())
        
        # 4. 保存到数据库（仿照VC脚本的update方式）
        if save_to_database(df_cleaned):
            print("\n✅ 数据清洗和保存完成！")
        else:
            print("\n❌ 数据保存失败！")
        
        return df_cleaned
        
    except Exception as e:
        print(f"❌ 数据处理过程中出现错误: {str(e)}")
        import traceback
        traceback.print_exc()
        return None


if __name__ == '__main__':
    script_start_time = datetime.now()
    print("-" * 50)
    print(f"Starting script {script_start_time}")
    print("-" * 50)

    error_info = None
    try:
        main()
    except Exception as e:
        error_info = traceback.format_exc()
        print(error_info)
        du.send_email(
            subject='WB KOL Video Online 数据更新失败', 
            body=f'WB KOL Video Online 数据更新失败，请检查日志。\n{error_info}', 
            send_email_address='dl-datahub@designlibro.com', 
            send_email_password='twIzb8w9UMZDbykN', 
            receive_email_address='jeff.huang@designlibro.com'
        )
    script_end_time = datetime.now()

    if error_info:
        content = f"Warning! Failed Script: {SCRIPT_NAME}\nStart Time:{script_start_time}\nError Info: {error_info}"
    else:
        content = (
            f"Success! Finished Script: {SCRIPT_NAME}\nStart Time:{script_start_time}\nEnd Time:{script_end_time}\n"
            + f"Time Elapsed: {round((script_end_time - script_start_time).seconds/60,2)}min"
        )

    if PRODUCTION == "False":
        if error_info:
            db.send_message_user(user_id=USER_ID, content=content)
        elif NOTIFICATION_ENABLED != "False":
            db.send_message_user(user_id=USER_ID, content=content)
    else:
        if error_info:
            db.send_message(chat_id=CHAT_ID, user_id=USER_ID, content=content)
        elif NOTIFICATION_ENABLED != "False":
            db.send_message(chat_id=CHAT_ID, user_id=USER_ID, content=content)


