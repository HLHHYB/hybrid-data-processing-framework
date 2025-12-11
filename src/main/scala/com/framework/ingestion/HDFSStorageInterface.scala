package com.framework.ingestion

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path, FileStatus}
import com.typesafe.scalalogging.LazyLogging
import scala.collection.mutable.ListBuffer
import scala.util.{Try, Success, Failure}
import java.io.{BufferedReader, InputStreamReader}
import java.net.URI

/**
 * HDFS存储接口类，负责与HDFS文件系统交互
 * 
 * @param hdfsUri HDFS NameNode URI
 * @param user HDFS用户名
 */
class HDFSStorageInterface(hdfsUri: String, user: String = "hadoop") extends LazyLogging {
  
  private var fileSystem: Option[FileSystem] = None
  private val configuration: Configuration = createConfiguration()
  
  /**
   * 创建Hadoop配置
   */
  private def createConfiguration(): Configuration = {
    val conf = new Configuration()
    
    // 设置HDFS相关配置
    conf.set("fs.defaultFS", hdfsUri)
    conf.set("fs.hdfs.impl", "org.apache.hadoop.hdfs.DistributedFileSystem")
    conf.set("fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem")
    
    // 设置用户
    System.setProperty("HADOOP_USER_NAME", user)
    conf.set("hadoop.job.ugi", user)
    
    // 设置客户端配置
    conf.setBoolean("fs.hdfs.impl.disable.cache", false)
    conf.setInt("dfs.client.use.datanode.hostname", 1)
    conf.setInt("dfs.replication", 1)
    
      // logger.info(s"Hadoop配置已创建: hdfsUri=$hdfsUri, user=$user")
    conf
  }
  
  /**
   * 初始化并获取FileSystem实例
   */
  private def getFileSystem(): FileSystem = {
    fileSystem.getOrElse {
      Try {
        val fs = FileSystem.get(new URI(hdfsUri), configuration, user)
        fileSystem = Some(fs)
      // logger.info(s"HDFS文件系统已连接: $hdfsUri")
        fs
      } match {
        case Success(fs) => fs
        case Failure(exception) =>
      // logger.error(s"连接HDFS失败: ${exception.getMessage}", exception)
          throw new RuntimeException(s"无法连接到HDFS: $hdfsUri", exception)
      }
    }
  }
  
  /**
   * 读取HDFS文件内容
   * 
   * @param path 文件路径
   * @return 文件内容字符串
   */
  def readFile(path: String): String = {
    val hdfsPath = new Path(path)
    
    Try {
      val fs = getFileSystem()
      
      if (!fs.exists(hdfsPath)) {
        throw new IllegalArgumentException(s"文件不存在: $path")
      }
      
      if (fs.isDirectory(hdfsPath)) {
        throw new IllegalArgumentException(s"路径是目录，不是文件: $path")
      }
      
      // logger.debug(s"开始读取HDFS文件: $path")
      
      val inputStream = fs.open(hdfsPath)
      try {
        val reader = new BufferedReader(new InputStreamReader(inputStream, "UTF-8"))
        try {
          val content = new StringBuilder
          var line: String = null
          
          while ({ line = reader.readLine(); line != null }) {
            content.append(line).append("\n")
          }
          
          val result = content.toString()
      // logger.info(s"成功读取HDFS文件: $path, 大小: ${result.length} 字符")
          result
        } finally {
          reader.close()
        }
      } finally {
        inputStream.close()
      }
      
    } match {
      case Success(content) => content
      case Failure(exception) =>
      // logger.error(s"读取HDFS文件失败: $path, 错误: ${exception.getMessage}", exception)
        throw new RuntimeException(s"读取HDFS文件失败: $path", exception)
    }
  }
  
  /**
   * 列出目录中的所有文件
   * 
   * @param directory 目录路径
   * @return 文件路径列表
   */
  def listFiles(directory: String): List[String] = {
    val hdfsPath = new Path(directory)
    
    Try {
      val fs = getFileSystem()
      
      if (!fs.exists(hdfsPath)) {
      // logger.warn(s"目录不存在: $directory")
        return List.empty
      }
      
      if (!fs.isDirectory(hdfsPath)) {
      // logger.warn(s"路径不是目录: $directory")
        return List.empty
      }
      
      // logger.debug(s"开始列出目录文件: $directory")
      
      val fileList = ListBuffer[String]()
      val iterator = fs.listFiles(hdfsPath, true)
      
      while (iterator.hasNext) {
        val fileStatus = iterator.next()
        if (fileStatus.isFile) {
          fileList += fileStatus.getPath.toString
        }
      }
      
      val result = fileList.toList
      // logger.info(s"成功列出目录文件: $directory, 文件数量: ${result.size}")
      result
      
    } match {
      case Success(files) => files
      case Failure(exception) =>
      // logger.error(s"列出目录文件失败: $directory, 错误: ${exception.getMessage}", exception)
        throw new RuntimeException(s"列出目录文件失败: $directory", exception)
    }
  }
  
  /**
   * 列出目录中的文件（非递归）
   * 
   * @param directory 目录路径
   * @return 文件路径列表
   */
  def listFilesNonRecursive(directory: String): List[String] = {
    val hdfsPath = new Path(directory)
    
    Try {
      val fs = getFileSystem()
      
      if (!fs.exists(hdfsPath)) {
      // logger.warn(s"目录不存在: $directory")
        return List.empty
      }
      
      if (!fs.isDirectory(hdfsPath)) {
      // logger.warn(s"路径不是目录: $directory")
        return List.empty
      }
      
      // logger.debug(s"开始列出目录文件（非递归）: $directory")
      
      val fileStatuses = fs.listStatus(hdfsPath)
      val result = fileStatuses.filter(_.isFile).map(_.getPath.toString).toList
      
      // logger.info(s"成功列出目录文件（非递归）: $directory, 文件数量: ${result.size}")
      result
      
    } match {
      case Success(files) => files
      case Failure(exception) =>
      // logger.error(s"列出目录文件失败（非递归）: $directory, 错误: ${exception.getMessage}", exception)
        throw new RuntimeException(s"列出目录文件失败（非递归）: $directory", exception)
    }
  }
  
  /**
   * 检查文件或目录是否存在
   * 
   * @param path 文件或目录路径
   * @return 是否存在
   */
  def exists(path: String): Boolean = {
    Try {
      val fs = getFileSystem()
      val hdfsPath = new Path(path)
      val exists = fs.exists(hdfsPath)
      
      // logger.debug(s"检查路径是否存在: $path -> $exists")
      exists
      
    } match {
      case Success(exists) => exists
      case Failure(exception) =>
      // logger.error(s"检查路径存在性失败: $path, 错误: ${exception.getMessage}", exception)
        false
    }
  }
  
  /**
   * 获取文件信息
   * 
   * @param path 文件路径
   * @return 文件信息Map
   */
  def getFileInfo(path: String): Map[String, Any] = {
    Try {
      val fs = getFileSystem()
      val hdfsPath = new Path(path)
      
      if (!fs.exists(hdfsPath)) {
        return Map("exists" -> false)
      }
      
      val fileStatus = fs.getFileStatus(hdfsPath)
      
      Map[String, Any](
        "exists" -> true,
        "path" -> fileStatus.getPath.toString,
        "isDirectory" -> fileStatus.isDirectory,
        "isFile" -> fileStatus.isFile,
        "length" -> fileStatus.getLen,
        "modificationTime" -> fileStatus.getModificationTime,
        "replication" -> fileStatus.getReplication.toInt,
        "blockSize" -> fileStatus.getBlockSize,
        "owner" -> fileStatus.getOwner,
        "group" -> fileStatus.getGroup,
        "permission" -> fileStatus.getPermission.toString
      )
      
    } match {
      case Success(info) => info
      case Failure(exception) =>
      // logger.error(s"获取文件信息失败: $path, 错误: ${exception.getMessage}", exception)
        Map("exists" -> false, "error" -> exception.getMessage)
    }
  }
  
  /**
   * 关闭HDFS连接
   */
  def close(): Unit = {
    fileSystem.foreach { fs =>
      Try {
        fs.close()
      // logger.info("HDFS文件系统连接已关闭")
      } match {
        case Success(_) => 
        case Failure(exception) =>
      // logger.warn(s"关闭HDFS连接时发生异常: ${exception.getMessage}", exception)
      }
    }
    fileSystem = None
  }
  
  /**
   * 获取连接状态
   */
  def isConnected: Boolean = {
    fileSystem.exists { fs =>
      Try {
        fs.getStatus != null
      }.getOrElse(false)
    }
  }
}

/**
 * HDFSStorageInterface伴生对象，提供工厂方法
 */
object HDFSStorageInterface extends LazyLogging {
  
  /**
   * 从配置创建HDFSStorageInterface实例
   */
  def fromConfig(config: com.typesafe.config.Config): HDFSStorageInterface = {
    val hdfsUri = config.getString("hdfs.namenode")
    val user = config.getString("hdfs.user")
    
      // logger.info(s"从配置创建HDFSStorageInterface: hdfsUri=$hdfsUri, user=$user")
    new HDFSStorageInterface(hdfsUri, user)
  }
  
  /**
   * 创建HDFSStorageInterface实例
   */
  def create(hdfsUri: String, user: String = "hadoop"): HDFSStorageInterface = {
      // logger.info(s"创建HDFSStorageInterface: hdfsUri=$hdfsUri, user=$user")
    new HDFSStorageInterface(hdfsUri, user)
  }
}